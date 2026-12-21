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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfigFactory;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlContainer;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlVersion;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.UniqueDatabase;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlConnectionUtils;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlSchema;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;

@Slf4j
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK},
        disabledReason =
                "Currently SPARK do not support cdc. In addition, currently only the zeta engine supports schema evolution for pr https://github.com/apache/seatunnel/pull/5125.")
public class MysqlCDCWithSchemaChangeIT extends TestSuiteBase implements TestResource {
    /**
     * The zeta schema-evolution path applies DDL and follow-up CDC records more slowly than a local
     * MySQL/MySQL comparison, especially on loaded CI runners.
     */
    private static final long SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS = 180_000L;

    /** Covers the longer convergence window for DDL plus data assertions in CI. */
    private static final long STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS = 300_000L;

    /** Allows timestamp columns to drift slightly while source and sink are converging in CI. */
    private static final int MAX_TIMESTAMP_DRIFT_SECONDS = 60;

    private static final String MYSQL_DATABASE = "shop";
    private static final String SOURCE_TABLE = "products";
    private static final String SINK_TABLE = "mysql_cdc_e2e_sink_table_with_schema_change";
    private static final String SINK_TABLE2 =
            "mysql_cdc_e2e_sink_table_with_schema_change_exactly_once";
    /** Dedicated sink table used by the event-type filter regression coverage. */
    private static final String SINK_TABLE_FILTER = "mysql_cdc_e2e_sink_table_schema_change_filter";

    /** Sink table fed through a {@code select *} SQL transform. */
    private static final String SINK_TABLE_SQL_STAR =
            "mysql_cdc_e2e_sink_table_with_schema_change_sql_star";

    /** Sink table fed through a projecting SQL transform with an expression column. */
    private static final String SINK_TABLE_SQL_PROJECTION =
            "mysql_cdc_e2e_sink_table_with_schema_change_sql_projection";

    /** Columns the projecting SQL transform emits, in the order the sink must keep them. */
    private static final List<String> SQL_PROJECTION_COLUMNS =
            Arrays.asList("double_weight", "id", "name", "weight");

    /**
     * Source side of the projection comparison. Values are cast to a fixed scale so FLOAT, DOUBLE
     * and DECIMAL representations compare equal before and after the operand type changes.
     */
    private static final String SQL_PROJECTION_SOURCE_QUERY =
            "select id, name, cast(weight as decimal(12,3)), cast(weight * 2 as decimal(12,3))"
                    + " from %s.%s order by id";

    /** Sink side of the projection comparison, reading the expression column by its alias. */
    private static final String SQL_PROJECTION_SINK_QUERY =
            "select id, name, cast(weight as decimal(12,3)), cast(double_weight as decimal(12,3))"
                    + " from %s.%s order by id";

    private static final String REPLACE_SOURCE_TABLE = "replace_schema_source";
    private static final String REPLACE_SINK_TABLE = "replace_schema_sink";
    private static final String COPY_SOURCE_TABLE = "copy_schema_source";
    private static final String COPY_SINK_TABLE = "copy_schema_sink";
    private static final String FILTER_COPY_SOURCE_TABLE = "filter_copy_schema_source";
    private static final String FILTER_COPY_SINK_TABLE = "filter_copy_schema_sink";
    private static final String FAN_OUT_COPY_SOURCE_TABLE = "fan_out_copy_schema_source";
    private static final String FAN_OUT_COPY_SINK_TABLE = "fan_out_copy_schema_sink";
    private static final String COPY_OVERWRITE_SOURCE_TABLE = "copy_overwrite_fan_out_source";
    private static final String COPY_OVERWRITE_FILTER_SINK_TABLE =
            "copy_overwrite_fan_out_filter_sink";
    private static final String ARRAY_COPY_SOURCE_TABLE = "array_copy_fan_out_source";
    private static final String ARRAY_COPY_SINK_TABLE = "array_copy_fan_out_sink";

    /** Stable projection used after add-column evolution to compare source and sink rows. */
    private static final String STABLE_QUERY =
            "select id,name,description,weight from %s.%s order by id";

    private static final String MYSQL_HOST = "mysql_cdc_e2e";
    private static final String MYSQL_USER_NAME = "mysqluser";
    private static final String MYSQL_USER_PASSWORD = "mysqlpw";

    private static final String QUERY = "select * from %s.%s";
    private static final String DESC = "desc %s.%s";
    private static final String PROJECTION_QUERY =
            "select id,name,description,weight,add_column1,add_column2,add_column3 from %s.%s;";
    /** Source table reused by both source databases in the multi-database schema-evolution case. */
    private static final String MULTI_DB_SAME_NAME_TABLE = "products";
    /** First source database for the multi-database schema-evolution routing scenario. */
    private static final String MULTI_DB_SOURCE_DATABASE_A = "multi_schema_shop_a";
    /** Second source database for the multi-database schema-evolution routing scenario. */
    private static final String MULTI_DB_SOURCE_DATABASE_B = "multi_schema_shop_b";
    /** First sink database that receives the table from {@link #MULTI_DB_SOURCE_DATABASE_A}. */
    private static final String MULTI_DB_SINK_DATABASE_A = "multi_schema_shop_a_sink";
    /** Second sink database that receives the table from {@link #MULTI_DB_SOURCE_DATABASE_B}. */
    private static final String MULTI_DB_SINK_DATABASE_B = "multi_schema_shop_b_sink";
    /** Job config used to validate schema evolution for same-name tables across databases. */
    private static final String MULTI_DB_SCHEMA_CHANGE_JOB_CONFIG =
            "/mysqlcdc_to_mysql_with_multi_db_same_name_schema_change.conf";
    /** SQL template that resets the multi-database schema-evolution fixture. */
    private static final String MULTI_DB_SCHEMA_CHANGE_INIT_TEMPLATE =
            "multi_db_same_name_schema_change";
    /** SQL template that triggers add-column DDL and post-DDL DML on both source databases. */
    private static final String MULTI_DB_SCHEMA_CHANGE_ADD_COLUMNS_TEMPLATE =
            "multi_db_same_name_add_columns";
    /** Strips inline SQL comments when a single template manages multiple databases at once. */
    private static final Pattern INLINE_SQL_COMMENT_PATTERN = Pattern.compile("^(.*)--.*$");
    /**
     * Marker emitted once the CDC reader leaves the snapshot phase and starts reading binlog events
     * for the captured tables.
     */
    private static final String INCREMENTAL_READ_MARKER =
            "Start incremental read task for incremental split";

    /**
     * Source table of the SET / ENUM DDL case. It carries SET / ENUM columns before the job starts,
     * so the snapshot path exercises them, and is altered again while the job runs.
     */
    private static final String SET_ENUM_SOURCE_TABLE = "products_with_set_enum";
    /** Sink table the SET / ENUM DDL case evolves. */
    private static final String SET_ENUM_SINK_TABLE = "mysql_cdc_e2e_sink_table_with_set_enum";
    /** Job config for the SET / ENUM DDL case. */
    private static final String SET_ENUM_SCHEMA_CHANGE_JOB_CONFIG =
            "/mysqlcdc_to_mysql_with_set_enum_schema_change.conf";
    /** SQL template that resets the SET / ENUM source and sink tables to their initial shape. */
    private static final String SET_ENUM_SCHEMA_CHANGE_INIT_TEMPLATE = "set_enum_schema_change";
    /** SQL template that adds and modifies SET / ENUM columns while the job is running. */
    private static final String SET_ENUM_SCHEMA_CHANGE_ALTER_TEMPLATE = "add_set_enum_columns";

    /** Source table of the case where DDL names existing columns in another case. */
    private static final String COLUMN_CASE_SOURCE_TABLE = "products_column_case";
    /** Sink table the column-name case evolves. */
    private static final String COLUMN_CASE_SINK_TABLE = "mysql_cdc_e2e_sink_table_column_case";
    /** Job config for the column-name case. */
    private static final String COLUMN_CASE_SCHEMA_CHANGE_JOB_CONFIG =
            "/mysqlcdc_to_mysql_with_column_name_case_schema_change.conf";
    /** SQL template that resets the column-name case source and sink tables. */
    private static final String COLUMN_CASE_SCHEMA_CHANGE_INIT_TEMPLATE =
            "column_name_case_schema_change";
    /** SQL template whose DDL names existing columns in another case while the job is running. */
    private static final String COLUMN_CASE_SCHEMA_CHANGE_ALTER_TEMPLATE = "column_name_case_alter";
    /**
     * Dedicated database of the {@code DESC} schema-fallback cases, so the tables the other cases
     * reset in {@code shop} cannot interfere with them.
     */
    private static final String DESC_FALLBACK_DATABASE = "mysql_schema_desc";
    /** Fixture table without a primary key: the fallback DDL must not contain a key clause. */
    private static final String DESC_NO_PK_TABLE = "no_pk_table";
    /** Control fixture table with a primary key: the fallback DDL must still declare it. */
    private static final String DESC_PK_TABLE = "pk_table";

    private static final MySqlContainer MYSQL_CONTAINER = createMySqlContainer(MySqlVersion.V8_0);

    private final UniqueDatabase shopDatabase =
            new UniqueDatabase(
                    MYSQL_CONTAINER, MYSQL_DATABASE, "mysqluser", "mysqlpw", MYSQL_DATABASE);

    private static MySqlContainer createMySqlContainer(MySqlVersion version) {
        return new MySqlContainer(version)
                .withConfigurationOverride("docker/server-gtids/my.cnf")
                .withSetupSQL("docker/setup.sql")
                .withNetwork(NETWORK)
                .withNetworkAliases(MYSQL_HOST)
                .withDatabaseName(MYSQL_DATABASE)
                .withUsername(MYSQL_USER_NAME)
                .withPassword(MYSQL_USER_PASSWORD)
                .withLogConsumer(
                        new Slf4jLogConsumer(DockerLoggerFactory.getLogger("mysql-docker-image")));
    }

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.ofClassName("com.mysql.cj.jdbc.Driver")
                            .copyTo(container, "/tmp/seatunnel/plugins/MySQL-CDC/lib");

    @Order(1)
    @TestTemplate
    public void testMysqlCdcWithSchemaEvolutionCase(TestContainer container)
            throws IOException, InterruptedException {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String jobConfigFile = "/mysqlcdc_to_mysql_with_schema_change.conf";
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        // waiting for case1 completed
        assertSchemaEvolutionForAddColumns(container, MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        // savepoint 1
        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());

        // case2 drop columns with cdc data at same time
        shopDatabase.setTemplateName("drop_columns").createAndInitialize();

        // restore 1
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // waiting for case2 completed
        assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        // savepoint 2
        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());

        // case3 change column name with cdc data at same time
        shopDatabase.setTemplateName("change_columns").createAndInitialize();

        // case4 modify column data type with cdc data at same time
        shopDatabase.setTemplateName("modify_columns").createAndInitialize();

        // restore 2
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // waiting for case3/case4 completed
        assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        // savepoint 3
        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());

        // case5 table comment change with cdc data at same time
        shopDatabase.setTemplateName("comment_changes").createAndInitialize();

        // restore 3
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // waiting for case5 completed – data must continue flowing after comment DDL
        assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        // verify the final source table comment was applied (tests comment update idempotency)
        assertSourceTableComment(
                MYSQL_DATABASE, SOURCE_TABLE, "Updated product catalog with sports equipment");
    }

    /** Verifies field binding after a live position shift and subsequent checkpoint restoration. */
    @Order(5)
    @TestTemplate
    public void testReplaceFieldBindingAfterSchemaChangeAndRestore(TestContainer container)
            throws Exception {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS shop." + REPLACE_SOURCE_TABLE);
            statement.execute("DROP TABLE IF EXISTS shop." + REPLACE_SINK_TABLE);
            statement.execute(
                    "CREATE TABLE shop."
                            + REPLACE_SOURCE_TABLE
                            + " (guard_value VARCHAR(64), name VARCHAR(64), title VARCHAR(64), id INT PRIMARY KEY)");
            statement.execute(
                    "CREATE TABLE shop."
                            + REPLACE_SINK_TABLE
                            + " LIKE shop."
                            + REPLACE_SOURCE_TABLE);
            statement.execute(
                    "INSERT INTO shop."
                            + REPLACE_SOURCE_TABLE
                            + " VALUES ('before guard', 'before name', 'before title', 1)");
        }
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String config = "/mysqlcdc_to_mysql_with_replace_schema_change.conf";
        CompletableFuture<?> execution =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                Assertions.assertEquals(
                                        0, container.executeJob(config, jobId).getExitCode());
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        Throwable testFailure = null;
        try {
            assertReplaceRow(execution, "'before prefix'", "after name", "after title");
            waitForReplaceIncrementalRead(container, execution);
            try (Connection connection = getJdbcConnection();
                    Statement statement = connection.createStatement()) {
                statement.execute(
                        "ALTER TABLE shop."
                                + REPLACE_SOURCE_TABLE
                                + " ADD COLUMN prefix VARCHAR(64) DEFAULT 'before prefix' FIRST");
                statement.execute(
                        "UPDATE shop."
                                + REPLACE_SOURCE_TABLE
                                + " SET name='before live', title='before changed' WHERE id=1");
            }
            assertReplaceRow(execution, "prefix", "after live", "after changed");
            Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());
            execution.get(60, TimeUnit.SECONDS);
            try (Connection connection = getJdbcConnection();
                    Statement statement = connection.createStatement()) {
                statement.execute(
                        "UPDATE shop."
                                + REPLACE_SOURCE_TABLE
                                + " SET name='before restored', title='before recovered' WHERE id=1");
            }
            execution =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    Assertions.assertEquals(
                                            0, container.restoreJob(config, jobId).getExitCode());
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });
            assertReplaceRow(execution, "prefix", "after restored", "after recovered");
        } catch (Exception | AssertionError failure) {
            testFailure = failure;
            throw failure;
        } finally {
            try {
                try {
                    container.cancelJob(jobId);
                } finally {
                    execution.get(60, TimeUnit.SECONDS);
                }
            } catch (Exception | AssertionError cleanupFailure) {
                if (testFailure != null) {
                    testFailure.addSuppressed(cleanupFailure);
                } else {
                    throw cleanupFailure;
                }
            }
        }
    }

    /** Verifies that Copy still binds by field name after a position shift and restore. */
    @Order(6)
    @TestTemplate
    public void testCopyFieldBindingAfterSchemaChangeAndRestore(TestContainer container)
            throws Exception {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS shop." + COPY_SOURCE_TABLE);
            statement.execute("DROP TABLE IF EXISTS shop." + COPY_SINK_TABLE);
            statement.execute(
                    "CREATE TABLE shop."
                            + COPY_SOURCE_TABLE
                            + " (guard_value VARCHAR(64), name VARCHAR(64), title VARCHAR(64), id INT PRIMARY KEY)");
            statement.execute(
                    "CREATE TABLE shop."
                            + COPY_SINK_TABLE
                            + " (guard_value VARCHAR(64), name VARCHAR(64), title VARCHAR(64), id INT PRIMARY KEY, name_copy VARCHAR(64))");
            statement.execute(
                    "INSERT INTO shop."
                            + COPY_SOURCE_TABLE
                            + " VALUES ('before guard', 'before name', 'before title', 1)");
        }
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String config = "/mysqlcdc_to_mysql_with_copy_schema_change.conf";
        CompletableFuture<?> execution =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                Assertions.assertEquals(
                                        0, container.executeJob(config, jobId).getExitCode());
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        Throwable testFailure = null;
        try {
            assertCopyRows(
                    execution,
                    Collections.singletonList(
                            Arrays.asList(
                                    "before guard",
                                    "before name",
                                    "before title",
                                    1,
                                    "before name")));
            waitForCopyIncrementalRead(container, execution, COPY_SOURCE_TABLE);
            Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());
            execution.get(60, TimeUnit.SECONDS);
            try (Connection connection = getJdbcConnection();
                    Statement statement = connection.createStatement()) {
                // Replayed with the checkpointed layout, before the DDL.
                statement.execute(
                        "UPDATE shop."
                                + COPY_SOURCE_TABLE
                                + " SET name='before restored' WHERE id=1");
                statement.execute(
                        "ALTER TABLE shop."
                                + COPY_SOURCE_TABLE
                                + " ADD COLUMN prefix VARCHAR(64) DEFAULT 'before prefix' FIRST");
                // Replayed with the new layout, after the DDL.
                statement.execute(
                        "INSERT INTO shop."
                                + COPY_SOURCE_TABLE
                                + " (guard_value, name, title, id)"
                                + " VALUES ('after guard', 'after name', 'after title', 2)");
            }
            execution =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    Assertions.assertEquals(
                                            0, container.restoreJob(config, jobId).getExitCode());
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });
            assertCopyRows(
                    execution,
                    Arrays.asList(
                            Arrays.asList(
                                    "before guard",
                                    "before restored",
                                    "before title",
                                    1,
                                    "before restored"),
                            Arrays.asList(
                                    "after guard", "after name", "after title", 2, "after name")));
        } catch (Exception | AssertionError failure) {
            testFailure = failure;
            throw failure;
        } finally {
            try {
                try {
                    container.cancelJob(jobId);
                } finally {
                    execution.get(60, TimeUnit.SECONDS);
                }
            } catch (Exception | AssertionError cleanupFailure) {
                if (testFailure != null) {
                    testFailure.addSuppressed(cleanupFailure);
                } else {
                    throw cleanupFailure;
                }
            }
        }
    }

    /**
     * Verifies that Copy placed after Filter keeps binding by field name when a source column is
     * moved first, instead of applying the column move again on top of the Filter output.
     */
    @Order(7)
    @TestTemplate
    public void testFilterAndCopyAfterSourceColumnMovesFirst(TestContainer container)
            throws Exception {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS shop." + FILTER_COPY_SOURCE_TABLE);
            statement.execute("DROP TABLE IF EXISTS shop." + FILTER_COPY_SINK_TABLE);
            statement.execute(
                    "CREATE TABLE shop."
                            + FILTER_COPY_SOURCE_TABLE
                            + " (name VARCHAR(64), city VARCHAR(32), id INT PRIMARY KEY)");
            statement.execute(
                    "CREATE TABLE shop."
                            + FILTER_COPY_SINK_TABLE
                            + " (name VARCHAR(64), city VARCHAR(32), id INT PRIMARY KEY, name_copy VARCHAR(64))");
            statement.execute(
                    "INSERT INTO shop."
                            + FILTER_COPY_SOURCE_TABLE
                            + " (name, city, id) VALUES ('Before', 'London', 1)");
        }

        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String config = "/mysqlcdc_to_mysql_with_filter_copy_schema_change.conf";
        CompletableFuture<?> execution =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                Assertions.assertEquals(
                                        0, container.executeJob(config, jobId).getExitCode());
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        // Check the target column type to confirm that the sink applied the DDL.
        String sinkRowsQuery =
                "SELECT sink.id, sink.name_copy, col.column_type FROM shop."
                        + FILTER_COPY_SINK_TABLE
                        + " sink JOIN information_schema.columns col"
                        + " ON col.table_schema = 'shop' AND col.table_name = '"
                        + FILTER_COPY_SINK_TABLE
                        + "' AND col.column_name = 'city' ORDER BY sink.id";
        Throwable testFailure = null;
        try {
            assertCopyRows(
                    execution,
                    sinkRowsQuery,
                    Collections.singletonList(Arrays.asList(1, "Before", "varchar(32)")));
            waitForCopyIncrementalRead(container, execution, FILTER_COPY_SOURCE_TABLE);
            try (Connection connection = getJdbcConnection();
                    Statement statement = connection.createStatement()) {
                statement.execute(
                        "ALTER TABLE shop."
                                + FILTER_COPY_SOURCE_TABLE
                                + " MODIFY COLUMN city VARCHAR(64) FIRST");
                statement.execute(
                        "INSERT INTO shop."
                                + FILTER_COPY_SOURCE_TABLE
                                + " (name, city, id) VALUES ('Alice', 'Paris', 2)");
            }
            assertCopyRows(
                    execution,
                    sinkRowsQuery,
                    Arrays.asList(
                            Arrays.asList(1, "Before", "varchar(64)"),
                            Arrays.asList(2, "Alice", "varchar(64)")));
        } catch (Exception | AssertionError failure) {
            testFailure = failure;
            throw failure;
        } finally {
            try {
                try {
                    container.cancelJob(jobId);
                } finally {
                    execution.get(60, TimeUnit.SECONDS);
                }
            } catch (Exception | AssertionError cleanupFailure) {
                if (testFailure != null) {
                    testFailure.addSuppressed(cleanupFailure);
                } else {
                    throw cleanupFailure;
                }
            }
        }
    }

    /**
     * Verifies that Copy writes the full row and copies {@code name} after MySQL CDC adds a column
     * before it, while the sibling Filter branch projects that new column out of its schema.
     */
    @TestTemplate
    public void testCopyWithSiblingFilterAfterFirstColumnAdded(TestContainer container)
            throws Exception {
        String sourceTable = "shop." + FAN_OUT_COPY_SOURCE_TABLE;
        String sinkTable = "shop." + FAN_OUT_COPY_SINK_TABLE;
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + sourceTable);
            statement.execute("DROP TABLE IF EXISTS " + sinkTable);
            statement.execute(
                    "CREATE TABLE "
                            + sourceTable
                            + " (name VARCHAR(64), city VARCHAR(32), id INT PRIMARY KEY)");
            statement.execute(
                    "CREATE TABLE "
                            + sinkTable
                            + " (name VARCHAR(64), city VARCHAR(32), id INT PRIMARY KEY, name_copy VARCHAR(64))");
            statement.execute("INSERT INTO " + sourceTable + " VALUES ('Before', 'London', 1)");
        }

        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String config = "/mysqlcdc_to_mysql_with_filter_copy_fan_out.conf";
        CompletableFuture<?> execution =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                Assertions.assertEquals(
                                        0, container.executeJob(config, jobId).getExitCode());
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        Throwable testFailure = null;
        try {
            assertCopyRows(
                    execution,
                    "SELECT name_copy FROM " + sinkTable + " WHERE id = 1",
                    Collections.singletonList(Collections.singletonList("Before")));
            // Run the DDL after the snapshot so the job receives it as a schema change event.
            waitForCopyIncrementalRead(container, execution, FAN_OUT_COPY_SOURCE_TABLE);
            try (Connection connection = getJdbcConnection();
                    Statement statement = connection.createStatement()) {
                statement.execute(
                        "ALTER TABLE " + sourceTable + " ADD COLUMN country VARCHAR(32) FIRST");
                statement.execute(
                        "INSERT INTO "
                                + sourceTable
                                + " (country, name, city, id) VALUES ('FR', 'Alice', 'Paris', 2)");
            }
            assertCopyRows(
                    execution,
                    "SELECT country, name, city, name_copy FROM " + sinkTable + " WHERE id = 2",
                    Collections.singletonList(Arrays.asList("FR", "Alice", "Paris", "Alice")));
        } catch (Exception | AssertionError failure) {
            testFailure = failure;
            throw failure;
        } finally {
            try {
                try {
                    container.cancelJob(jobId);
                } finally {
                    execution.get(60, TimeUnit.SECONDS);
                }
            } catch (Exception | AssertionError cleanupFailure) {
                if (testFailure != null) {
                    testFailure.addSuppressed(cleanupFailure);
                } else {
                    throw cleanupFailure;
                }
            }
        }
    }

    /**
     * Filter must retain the source value when Copy overwrites name_copy in either branch order.
     */
    @TestTemplate
    public void testSiblingFilterKeepsSourceValueWhenCopyOverwritesColumn(TestContainer container)
            throws Exception {
        checkCopyOverwrite(container, "/mysqlcdc_to_mysql_with_copy_overwrite_fan_out.conf");
        checkCopyOverwrite(
                container, "/mysqlcdc_to_mysql_with_copy_overwrite_fan_out_reversed.conf");
    }

    private void checkCopyOverwrite(TestContainer container, String config) throws Exception {
        String sourceTable = "shop." + COPY_OVERWRITE_SOURCE_TABLE;
        String sinkTable = "shop." + COPY_OVERWRITE_FILTER_SINK_TABLE;
        String siblingTable = "shop.copy_overwrite_fan_out_copy_sink";
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + sourceTable);
            statement.execute("DROP TABLE IF EXISTS " + sinkTable);
            statement.execute("DROP TABLE IF EXISTS " + siblingTable);
            statement.execute(
                    "CREATE TABLE "
                            + siblingTable
                            + " (name VARCHAR(64), city VARCHAR(32), id INT PRIMARY KEY, name_copy VARCHAR(64))");
            statement.execute(
                    "CREATE TABLE "
                            + sourceTable
                            + " (name VARCHAR(64), city VARCHAR(32), id INT PRIMARY KEY)");
            statement.execute(
                    "CREATE TABLE " + sinkTable + " (name VARCHAR(64), id INT PRIMARY KEY)");
            statement.execute("INSERT INTO " + sourceTable + " VALUES ('Before', 'London', 1)");
        }

        runCopyJob(
                container,
                config,
                execution -> {
                    assertCopyRows(
                            execution,
                            "SELECT name FROM " + sinkTable + " WHERE id = 1",
                            Collections.singletonList(Collections.singletonList("Before")));
                    waitForCopyIncrementalRead(container, execution, COPY_OVERWRITE_SOURCE_TABLE);
                    try (Connection connection = getJdbcConnection();
                            Statement statement = connection.createStatement()) {
                        statement.execute(
                                "ALTER TABLE "
                                        + sourceTable
                                        + " ADD COLUMN name_copy VARCHAR(32) FIRST");
                        statement.execute(
                                "INSERT INTO "
                                        + sourceTable
                                        + " (name_copy, name, city, id)"
                                        + " VALUES ('raw', 'Alice', 'Paris', 2)");
                    }
                    assertCopyRows(
                            execution,
                            "SELECT name_copy, name FROM " + sinkTable + " WHERE id = 2",
                            Collections.singletonList(Arrays.asList("raw", "Alice")));
                    assertCopyRows(
                            execution,
                            "SELECT name_copy, name, city FROM " + siblingTable + " WHERE id = 2",
                            Collections.singletonList(Arrays.asList("Alice", "Alice", "Paris")));
                });
    }

    /** Both branch orders must preserve numeric array elements after score changes to INT. */
    @TestTemplate
    public void testCopyAfterSqlArrayWithSiblingFilterAfterTypeChange(TestContainer container)
            throws Exception {
        checkArrayCopy(container, "/mysqlcdc_to_mysql_with_sql_array_copy_fan_out.conf");
        checkArrayCopy(container, "/mysqlcdc_to_mysql_with_sql_array_copy_fan_out_reversed.conf");
    }

    private void checkArrayCopy(TestContainer container, String config) throws Exception {
        String sourceTable = "shop." + ARRAY_COPY_SOURCE_TABLE;
        String sinkTable = "shop." + ARRAY_COPY_SINK_TABLE;
        String siblingTable = "shop.array_copy_fan_out_filter_sink";
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + sourceTable);
            statement.execute("DROP TABLE IF EXISTS " + sinkTable);
            statement.execute("DROP TABLE IF EXISTS " + siblingTable);
            statement.execute(
                    "CREATE TABLE " + siblingTable + " (id INT PRIMARY KEY, score DOUBLE)");
            statement.execute(
                    "CREATE TABLE " + sourceTable + " (score DOUBLE, id INT PRIMARY KEY)");
            statement.execute(
                    "CREATE TABLE "
                            + sinkTable
                            + " (id INT PRIMARY KEY, max_score DOUBLE, min_score DOUBLE)");
            statement.execute("INSERT INTO " + sourceTable + " VALUES (2.5, 1)");
        }

        runCopyJob(
                container,
                config,
                execution -> {
                    assertCopyRows(
                            execution,
                            "SELECT id, max_score, min_score FROM " + sinkTable + " ORDER BY id",
                            Collections.singletonList(Arrays.asList(1, 2.5, 1.5)));
                    waitForCopyIncrementalRead(container, execution, ARRAY_COPY_SOURCE_TABLE);
                    try (Connection connection = getJdbcConnection();
                            Statement statement = connection.createStatement()) {
                        statement.execute(
                                "ALTER TABLE " + sourceTable + " MODIFY COLUMN score INT");
                        statement.execute("INSERT INTO " + sourceTable + " VALUES (7, 2)");
                    }
                    assertCopyRows(
                            execution,
                            "SELECT id, max_score, min_score FROM " + sinkTable + " ORDER BY id",
                            Arrays.asList(Arrays.asList(1, 2.5, 1.5), Arrays.asList(2, 7.0, 1.5)));
                    assertCopyRows(
                            execution,
                            "SELECT score FROM " + siblingTable + " WHERE id = 2",
                            Collections.singletonList(Collections.singletonList(7)));
                });
    }

    /** Checks to run while the streaming job is active. */
    @FunctionalInterface
    private interface CopyJobSteps {
        void run(CompletableFuture<?> execution) throws Exception;
    }

    /**
     * Cancels the job after the checks and preserves the original failure if cleanup also fails.
     */
    private void runCopyJob(TestContainer container, String config, CopyJobSteps steps)
            throws Exception {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<?> execution =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                Assertions.assertEquals(
                                        0, container.executeJob(config, jobId).getExitCode());
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        Throwable testFailure = null;
        try {
            steps.run(execution);
        } catch (Exception | AssertionError failure) {
            testFailure = failure;
            throw failure;
        } finally {
            try {
                try {
                    container.cancelJob(jobId);
                } finally {
                    execution.get(60, TimeUnit.SECONDS);
                }
            } catch (Exception | AssertionError cleanupFailure) {
                if (testFailure != null) {
                    testFailure.addSuppressed(cleanupFailure);
                } else {
                    throw cleanupFailure;
                }
            }
        }
    }

    private void waitForCopyIncrementalRead(
            TestContainer container, CompletableFuture<?> execution, String sourceTable) {
        await().atMost(DEFAULT_TABLE_SYNC_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            if (execution.isCompletedExceptionally()) {
                                execution.join();
                            }
                            Assertions.assertTrue(
                                    Arrays.stream(container.getServerLogs().split("\\R"))
                                            .anyMatch(
                                                    line ->
                                                            line.contains(INCREMENTAL_READ_MARKER)
                                                                    && line.contains(
                                                                            MYSQL_DATABASE
                                                                                    + "."
                                                                                    + sourceTable)),
                                    "Copy source has not started incremental reading");
                        });
    }

    private void assertCopyRows(CompletableFuture<?> execution, List<List<Object>> expectedRows) {
        assertCopyRows(
                execution,
                "SELECT guard_value,name,title,id,name_copy FROM shop."
                        + COPY_SINK_TABLE
                        + " ORDER BY id",
                expectedRows);
    }

    private void assertCopyRows(
            CompletableFuture<?> execution, String sinkRowsQuery, List<List<Object>> expectedRows) {
        await().atMost(STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .ignoreExceptionsMatching(
                        error ->
                                error.getCause() instanceof SQLException
                                        && ((SQLException) error.getCause()).getErrorCode() == 1054)
                .untilAsserted(
                        () -> {
                            if (execution.isCompletedExceptionally()) {
                                execution.join();
                            }
                            Assertions.assertEquals(expectedRows, query(sinkRowsQuery));
                        });
    }

    private void waitForReplaceIncrementalRead(
            TestContainer container, CompletableFuture<?> execution) {
        await().atMost(DEFAULT_TABLE_SYNC_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            if (execution.isCompletedExceptionally()) {
                                execution.join();
                            }
                            Assertions.assertTrue(
                                    Arrays.stream(container.getServerLogs().split("\\R"))
                                            .anyMatch(
                                                    line ->
                                                            line.contains(INCREMENTAL_READ_MARKER)
                                                                    && line.contains(
                                                                            MYSQL_DATABASE
                                                                                    + "."
                                                                                    + REPLACE_SOURCE_TABLE)),
                                    "The Replace source has not started incremental reading");
                        });
    }

    private void assertReplaceRow(
            CompletableFuture<?> execution, String prefixExpression, String name, String title) {
        await().atMost(STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .ignoreExceptionsMatching(
                        error ->
                                error.getCause() instanceof SQLException
                                        && ((SQLException) error.getCause()).getErrorCode() == 1054)
                .untilAsserted(
                        () -> {
                            if (execution.isCompletedExceptionally()) {
                                execution.join();
                            }
                            Assertions.assertEquals(
                                    Arrays.asList(
                                            Arrays.asList(
                                                    "before prefix",
                                                    "before guard",
                                                    name,
                                                    title,
                                                    1)),
                                    query(
                                            "SELECT "
                                                    + prefixExpression
                                                    + ",guard_value,name,title,id FROM shop."
                                                    + REPLACE_SINK_TABLE
                                                    + " ORDER BY id"));
                        });
    }

    @Order(2)
    @TestTemplate
    public void testMysqlCdcWithSchemaEvolutionCaseExactlyOnce(TestContainer container) {

        shopDatabase.setTemplateName("shop").createAndInitialize();
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(
                                "/mysqlcdc_to_mysql_with_schema_change_exactly_once.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        assertSchemaEvolution(container, MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE2);
    }

    /**
     * A {@code select *} SQL transform between the CDC source and the JDBC sink must let the sink
     * evolve exactly like it does without a transform: through a savepoint and a restore with a DDL
     * applied while the job is stopped, through the cases applied to the running job, and through a
     * rename that reuses the old name and a drop that re-creates the dropped name, each in one
     * statement.
     */
    @Order(5)
    @TestTemplate
    public void testMysqlCdcWithSchemaEvolutionThroughSqlStarTransform(TestContainer container)
            throws IOException, InterruptedException {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String jobConfigFile = "/mysqlcdc_to_mysql_with_schema_change_sql_star.conf";
        shopDatabase.setTemplateName("shop").createAndInitialize();
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        // case1 add columns with cdc data at same time
        assertSchemaEvolutionForAddColumns(
                container, MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE_SQL_STAR);

        // savepoint, then case2 drop columns while the job is stopped: on restore the source emits
        // the checkpoint schema, the transform resynchronises from it and translates the drop that
        // follows in the binlog against that state
        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());
        shopDatabase.setTemplateName("drop_columns").createAndInitialize();
        restoreJobAsync(container, jobConfigFile, jobId);
        assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE_SQL_STAR);

        // case3 to case5 with the restored job running
        assertCaseByDdlName("change_columns", MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE_SQL_STAR);
        assertCaseByDdlName("modify_columns", MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE_SQL_STAR);
        assertCaseByDdlName("comment_changes", MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE_SQL_STAR);
        assertSourceTableComment(
                MYSQL_DATABASE, SOURCE_TABLE, "Updated product catalog with sports equipment");

        // case6 rename with name reuse, then drop and re-create, each in one statement; the sink
        // applies DROP and ADD as two statements, so a poll can hit the moment in between
        shopDatabase.setTemplateName("rename_reuse_columns").createAndInitialize();
        assertTableStructureAndDataTolerant(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE_SQL_STAR);
    }

    /**
     * A projecting SQL transform absorbs changes to columns it does not project, forwards a modify
     * of a referenced column with the source type, keeps working across a savepoint and a restore
     * both without and with a DDL applied while the job is stopped (FLOAT to DECIMAL turns {@code
     * weight * 2} from DOUBLE into DECIMAL), translates a DDL that follows the restore, and turns a
     * drop plus re-add of a referenced column into a drop plus re-add of the sink column.
     */
    @Order(6)
    @TestTemplate
    public void testMysqlCdcWithSchemaEvolutionThroughSqlProjectionTransform(
            TestContainer container) throws IOException, InterruptedException {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String jobConfigFile = "/mysqlcdc_to_mysql_with_schema_change_sql_projection.conf";
        shopDatabase.setTemplateName("shop").createAndInitialize();
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        assertSqlProjectionConverges(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS);
        waitForIncrementalRead(container, MYSQL_DATABASE + "." + SOURCE_TABLE);

        // add, drop and rename of columns the projection does not reference are absorbed
        shopDatabase.setTemplateName("add_columns").createAndInitialize();
        assertSqlProjectionConverges(STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS);
        shopDatabase.setTemplateName("drop_columns").createAndInitialize();
        assertSqlProjectionConverges(STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS);
        shopDatabase.setTemplateName("change_columns").createAndInitialize();
        assertSqlProjectionConverges(STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS);

        // a modify of a referenced column reaches the sink with the source type
        shopDatabase.setTemplateName("modify_columns").createAndInitialize();
        assertSqlProjectionConverges(STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS);
        assertSinkColumnType(SINK_TABLE_SQL_PROJECTION, "name", "longtext");

        // savepoint, rows only while the job is stopped, restore: the checkpoint schema equals the
        // planning-time schema, so no restore event is emitted and the rows must land through the
        // transform as they are
        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());
        shopDatabase.setTemplateName("rows_only_after_restore").createAndInitialize();
        restoreJobAsync(container, jobConfigFile, jobId);
        assertSqlProjectionConverges(STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS);

        // savepoint, operand type change while the job is stopped, restore: the checkpoint schema
        // differs from the planning-time schema, so the source's restore event resynchronises the
        // transform first and the modify is then translated against that state; weight * 2 is
        // DOUBLE for a FLOAT operand and becomes DECIMAL(12,3) once weight is DECIMAL(12,3)
        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());
        shopDatabase.setTemplateName("modify_weight_type").createAndInitialize();
        restoreJobAsync(container, jobConfigFile, jobId);
        assertSqlProjectionConverges(STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS);
        assertSinkColumnType(SINK_TABLE_SQL_PROJECTION, "weight", "decimal(12,3)");
        assertSinkColumnType(SINK_TABLE_SQL_PROJECTION, "double_weight", "decimal(12,3)");

        // a drop plus re-add of a referenced column in one statement, applied to the restored job,
        // re-creates the sink column
        shopDatabase.setTemplateName("drop_readd_projected").createAndInitialize();
        assertSqlProjectionConverges(STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS);
        assertSinkColumnType(SINK_TABLE_SQL_PROJECTION, "name", "varchar(64)");
    }

    /** Restores the job from its savepoint in the background, the way the job itself is started. */
    private static void restoreJobAsync(
            TestContainer container, String jobConfigFile, String jobId) {
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });
    }

    /**
     * Waits until the sink table matches the source table for structure and data while a column is
     * being dropped and re-created. The sink executes DROP and ADD as two statements, so a query
     * issued in between fails with an unknown column; such polls are retried until the timeout.
     */
    private void assertTableStructureAndDataTolerant(
            String database, String sourceTable, String sinkTable) {
        await().ignoreExceptions()
                .atMost(DEFAULT_TABLE_SYNC_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertSchemaDescriptionEqualsIgnoringColumnOrder(
                                        database, sourceTable, sinkTable));
        await().ignoreExceptions()
                .atMost(DEFAULT_TABLE_SYNC_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertTableDataEqualsBySourceColumnOrder(
                                        database, sourceTable, sinkTable, null));
    }

    /**
     * Waits until the projection sink holds exactly the projected columns and data. Queries that
     * fail while the sink is between two DDL statements of one composite are retried.
     */
    private void assertSqlProjectionConverges(long timeoutMs) {
        await().ignoreExceptions()
                .atMost(timeoutMs, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<String> sinkColumns =
                                    getColumnNames(MYSQL_DATABASE, SINK_TABLE_SQL_PROJECTION)
                                            .stream()
                                            .map(String::toLowerCase)
                                            .sorted()
                                            .collect(Collectors.toList());
                            Assertions.assertEquals(SQL_PROJECTION_COLUMNS, sinkColumns);
                            Assertions.assertIterableEquals(
                                    query(
                                            String.format(
                                                    SQL_PROJECTION_SOURCE_QUERY,
                                                    MYSQL_DATABASE,
                                                    SOURCE_TABLE)),
                                    query(
                                            String.format(
                                                    SQL_PROJECTION_SINK_QUERY,
                                                    MYSQL_DATABASE,
                                                    SINK_TABLE_SQL_PROJECTION)));
                        });
    }

    /** Waits until DESCRIBE reports the expected MySQL type for one sink column. */
    private void assertSinkColumnType(String table, String column, String expectedType) {
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedType,
                                        query(String.format(DESC, MYSQL_DATABASE, table)).stream()
                                                .filter(
                                                        row ->
                                                                column.equalsIgnoreCase(
                                                                        String.valueOf(row.get(0))))
                                                .map(
                                                        row ->
                                                                String.valueOf(row.get(1))
                                                                        .toLowerCase())
                                                .findFirst()
                                                .orElse(null)));
    }

    /** Default wait used while polling the shared-name multi-database source tables. */
    private static final long DEFAULT_TABLE_SYNC_TIMEOUT_MS = 60000L;

    /** Extended wait for the downstream tables after the second source database starts syncing. */
    private static final long MULTI_DB_TABLE_SYNC_TIMEOUT_MS = 180000L;

    /**
     * Verifies that two upstream databases can expose the same table name, evolve that schema, and
     * still land in different downstream databases without mixing data or DDL.
     */
    @Order(4)
    @TestTemplate
    public void testMysqlCdcWithMultiDatabaseSameTableSchemaEvolution(TestContainer container) {
        executeSqlTemplate(MULTI_DB_SCHEMA_CHANGE_INIT_TEMPLATE);
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(MULTI_DB_SCHEMA_CHANGE_JOB_CONFIG);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        // Once the job submission succeeds, both sink tables must first catch up with their
        // matching source tables before the DDL phase starts. This keeps the DDL and later DML
        // assertions focused on post-snapshot schema evolution instead of snapshot warm-up lag.
        assertTableStructureAndData(
                MULTI_DB_SOURCE_DATABASE_A,
                MULTI_DB_SAME_NAME_TABLE,
                MULTI_DB_SINK_DATABASE_A,
                MULTI_DB_SAME_NAME_TABLE,
                MULTI_DB_TABLE_SYNC_TIMEOUT_MS);
        assertTableStructureAndData(
                MULTI_DB_SOURCE_DATABASE_B,
                MULTI_DB_SAME_NAME_TABLE,
                MULTI_DB_SINK_DATABASE_B,
                MULTI_DB_SAME_NAME_TABLE,
                MULTI_DB_TABLE_SYNC_TIMEOUT_MS);

        // The DDL phase must start only after the CDC reader switches from snapshot discovery to
        // binlog consumption for both same-name source tables.
        waitForIncrementalRead(
                container,
                MULTI_DB_TABLE_SYNC_TIMEOUT_MS,
                MULTI_DB_SOURCE_DATABASE_A + "." + MULTI_DB_SAME_NAME_TABLE,
                MULTI_DB_SOURCE_DATABASE_B + "." + MULTI_DB_SAME_NAME_TABLE);

        executeSqlTemplate(MULTI_DB_SCHEMA_CHANGE_ADD_COLUMNS_TEMPLATE);

        assertTableStructureAndData(
                MULTI_DB_SOURCE_DATABASE_A,
                MULTI_DB_SAME_NAME_TABLE,
                MULTI_DB_SINK_DATABASE_A,
                MULTI_DB_SAME_NAME_TABLE,
                MULTI_DB_TABLE_SYNC_TIMEOUT_MS);
        assertTableStructureAndData(
                MULTI_DB_SOURCE_DATABASE_B,
                MULTI_DB_SAME_NAME_TABLE,
                MULTI_DB_SINK_DATABASE_B,
                MULTI_DB_SAME_NAME_TABLE,
                MULTI_DB_TABLE_SYNC_TIMEOUT_MS);
    }

    /**
     * Regression for issue #11044. With {@code schema-changes.exclude = ["drop.column"]}: a dropped
     * column must NOT propagate to the sink, and the concurrent data changes must still reach the
     * sink.
     *
     * <p>The dropped column here is intentionally <b>NULLABLE</b>. #11044 is event-type filtering
     * only and does not define a schema-change data-handling policy, so the source writes {@code
     * null} for a retained-but-no-longer-supplied column. Excluding {@code drop.column} for a NOT
     * NULL column is a known limitation deferred to a future behavior-policy feature.
     */
    @Order(3)
    @TestTemplate
    public void testMysqlCdcSchemaChangeEventTypeFilter(TestContainer container) {
        shopDatabase.setTemplateName("shop").createAndInitialize();
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob("/mysqlcdc_to_mysql_with_schema_change_filter.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        // initial snapshot synced
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(
                                                        STABLE_QUERY,
                                                        MYSQL_DATABASE,
                                                        SOURCE_TABLE)),
                                        query(
                                                String.format(
                                                        STABLE_QUERY,
                                                        MYSQL_DATABASE,
                                                        SINK_TABLE_FILTER))));

        // add.column is NOT excluded
        shopDatabase.setTemplateName("add_columns_filter").createAndInitialize();
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        columnExists(
                                                MYSQL_DATABASE, SINK_TABLE_FILTER, "add_column1"),
                                        "add.column should propagate to the sink"));

        // drop.column IS excluded; this template also inserts/updates/deletes rows at the same time
        shopDatabase.setTemplateName("drop_columns_filter").createAndInitialize();

        // regression: the concurrent data changes must still reach the sink
        await().atMost(STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(
                                                        STABLE_QUERY,
                                                        MYSQL_DATABASE,
                                                        SOURCE_TABLE)),
                                        query(
                                                String.format(
                                                        STABLE_QUERY,
                                                        MYSQL_DATABASE,
                                                        SINK_TABLE_FILTER))));

        // Row-level hardening: every INSERT, UPDATE, and DELETE must be reflected in the sink.
        List<List<Object>> sourceRows =
                query(String.format(STABLE_QUERY, MYSQL_DATABASE, SOURCE_TABLE));
        List<List<Object>> sinkRows =
                query(String.format(STABLE_QUERY, MYSQL_DATABASE, SINK_TABLE_FILTER));
        Assertions.assertEquals(
                sourceRows.size(),
                sinkRows.size(),
                "sink row count must match source after the concurrent INSERT/UPDATE/DELETE");
        Assertions.assertTrue(
                sinkRows.stream().noneMatch(row -> ((Number) row.get(0)).intValue() == 102),
                "rows deleted at the source must also be deleted in the sink");
        Assertions.assertTrue(
                sinkRows.stream().anyMatch(row -> ((Number) row.get(0)).intValue() == 110),
                "rows inserted at the source must appear in the sink");
        assertSinkNameEquals(sinkRows, 101, "dailai");

        // the excluded drop.column must NOT have been applied to the sink schema
        Assertions.assertTrue(
                columnExists(MYSQL_DATABASE, SINK_TABLE_FILTER, "add_column1"),
                "drop.column was excluded, so the sink must keep the column the source dropped");
    }

    /**
     * Covers the DDL a same-dialect MySQL sink builds for {@code SET} / {@code ENUM} columns.
     *
     * <p>When the source dialect matches the sink dialect, schema-change statements are built from
     * the column's source type expression rather than from the reconverted type, so an expression
     * that lost the option list ({@code SET(5)} instead of {@code SET('a','b','c')}) is only
     * rejected once MySQL executes it. This case therefore alters the source table while the job is
     * running and compares the resulting column definitions on both sides.
     */
    @Order(5)
    @TestTemplate
    public void testMysqlCdcWithSetAndEnumColumnSchemaChange(TestContainer container)
            throws IOException, InterruptedException {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        shopDatabase.setTemplateName(SET_ENUM_SCHEMA_CHANGE_INIT_TEMPLATE).createAndInitialize();

        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(SET_ENUM_SCHEMA_CHANGE_JOB_CONFIG, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        // SET / ENUM columns that exist before the job starts must replicate as STRING values
        assertTableStructureAndData(MYSQL_DATABASE, SET_ENUM_SOURCE_TABLE, SET_ENUM_SINK_TABLE);

        // add SET / ENUM columns and widen an existing SET column while the job is running
        waitForIncrementalRead(container, MYSQL_DATABASE + "." + SET_ENUM_SOURCE_TABLE);
        shopDatabase.setTemplateName(SET_ENUM_SCHEMA_CHANGE_ALTER_TEMPLATE).createAndInitialize();
        assertTableStructureAndData(
                MYSQL_DATABASE,
                SET_ENUM_SOURCE_TABLE,
                MYSQL_DATABASE,
                SET_ENUM_SINK_TABLE,
                SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS);

        // explicit per-column assertion, so a regression reports SET(5) instead of a DESCRIBE diff
        assertColumnTypeEquals(SET_ENUM_SOURCE_TABLE, SET_ENUM_SINK_TABLE, "c_set");
        assertColumnTypeEquals(SET_ENUM_SOURCE_TABLE, SET_ENUM_SINK_TABLE, "c_enum");
        assertColumnTypeEquals(SET_ENUM_SOURCE_TABLE, SET_ENUM_SINK_TABLE, "c_set_added");
        assertColumnTypeEquals(SET_ENUM_SOURCE_TABLE, SET_ENUM_SINK_TABLE, "c_enum_added");
    }

    /**
     * MySQL column names are case-insensitive, so DDL may name an existing column in another case,
     * for example {@code AFTER NAME} for the column {@code name}. The job must apply such ADD
     * AFTER, MODIFY AFTER, CHANGE and DROP statements, and a CHANGE that renames a column only by
     * case, to the column the table has, keep its values and keep running.
     */
    @Order(6)
    @TestTemplate
    public void testMysqlCdcWithColumnNamedInAnotherCase(TestContainer container)
            throws IOException, InterruptedException {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        shopDatabase.setTemplateName(COLUMN_CASE_SCHEMA_CHANGE_INIT_TEMPLATE).createAndInitialize();

        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(COLUMN_CASE_SCHEMA_CHANGE_JOB_CONFIG, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        assertTableStructureAndData(
                MYSQL_DATABASE, COLUMN_CASE_SOURCE_TABLE, COLUMN_CASE_SINK_TABLE);

        waitForIncrementalRead(container, MYSQL_DATABASE + "." + COLUMN_CASE_SOURCE_TABLE);
        shopDatabase
                .setTemplateName(COLUMN_CASE_SCHEMA_CHANGE_ALTER_TEMPLATE)
                .createAndInitialize();
        // MySQL renames the source column to NOTE on "modify column NOTE", while Debezium keeps
        // note, and so do the change records and the sink: compare the names ignoring case.
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        descIgnoringNameCase(
                                                MYSQL_DATABASE, COLUMN_CASE_SOURCE_TABLE),
                                        descIgnoringNameCase(
                                                MYSQL_DATABASE, COLUMN_CASE_SINK_TABLE)));
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertTableDataEqualsBySourceColumnOrder(
                                        MYSQL_DATABASE,
                                        COLUMN_CASE_SOURCE_TABLE,
                                        MYSQL_DATABASE,
                                        COLUMN_CASE_SINK_TABLE,
                                        null));

        Assertions.assertTrue(columnExists(MYSQL_DATABASE, COLUMN_CASE_SINK_TABLE, "note"));
        Assertions.assertTrue(columnExists(MYSQL_DATABASE, COLUMN_CASE_SINK_TABLE, "details"));
        Assertions.assertFalse(columnExists(MYSQL_DATABASE, COLUMN_CASE_SINK_TABLE, "description"));
        Assertions.assertFalse(columnExists(MYSQL_DATABASE, COLUMN_CASE_SINK_TABLE, "weight"));
    }

    /** DESCRIBE rows with lower-case column names, sorted by name. */
    private List<List<Object>> descIgnoringNameCase(String database, String table) {
        List<List<Object>> rows = new ArrayList<>();
        for (List<Object> row : query(String.format(DESC, database, table))) {
            List<Object> copy = new ArrayList<>(row);
            copy.set(0, String.valueOf(row.get(0)).toLowerCase(Locale.ROOT));
            rows.add(copy);
        }
        return normalizeDescRows(rows);
    }

    /**
     * Covers the {@code DESC} schema fallback of {@link MySqlSchema} for a table without a primary
     * key.
     *
     * <p>{@link MySqlSchema#readTableSchemaByDesc} builds a synthetic {@code CREATE TABLE}
     * statement from the output of {@code DESC <table>} and feeds it to the Debezium DDL parser.
     * For a table without a primary key that statement used to end with an empty {@code PRIMARY KEY
     * ()} clause, which is not valid SQL: the parser rejects the statement, no schema change event
     * is produced and the table schema ends up missing (in a job this surfaces as {@code Can't
     * obtain schema for table <table>}).
     *
     * <p>These cases only need the MySQL container, not a SeaTunnel distribution, so they run as
     * plain JUnit 5 tests on the shared {@link #MYSQL_CONTAINER} instead of a {@code TestTemplate}
     * invocation.
     */
    @Test
    public void testDescTableWithoutPrimaryKey() throws Exception {
        createDescFallbackFixture();
        TableId noPkTableId = descFallbackTableId(DESC_NO_PK_TABLE);
        TableChanges.TableChange tableChange = readTableSchemaByDesc(noPkTableId, false);

        Assertions.assertNotNull(tableChange, "no table change was produced for " + noPkTableId);
        Assertions.assertEquals(noPkTableId, tableChange.getId());
        Assertions.assertEquals(TableChanges.TableChangeType.CREATE, tableChange.getType());

        Table table = tableChange.getTable();
        Assertions.assertNotNull(table);
        Assertions.assertEquals(Arrays.asList("id", "name"), tableColumnNames(table));
        Assertions.assertTrue(
                table.primaryKeyColumnNames().isEmpty(),
                "a table without a primary key must not report primary key columns, but got "
                        + table.primaryKeyColumnNames());
        Assertions.assertEquals("INT", table.columnWithName("id").typeName());
        Assertions.assertEquals("VARCHAR", table.columnWithName("name").typeName());
    }

    /**
     * Control case for {@link #testDescTableWithoutPrimaryKey()}: the {@code DESC} fallback DDL of
     * a table with a primary key must still declare that key.
     */
    @Test
    public void testDescTableWithPrimaryKey() throws Exception {
        createDescFallbackFixture();
        TableId pkTableId = descFallbackTableId(DESC_PK_TABLE);
        TableChanges.TableChange tableChange = readTableSchemaByDesc(pkTableId, true);

        Assertions.assertNotNull(tableChange, "no table change was produced for " + pkTableId);
        Assertions.assertEquals(pkTableId, tableChange.getId());
        Assertions.assertEquals(TableChanges.TableChangeType.CREATE, tableChange.getType());

        Table table = tableChange.getTable();
        Assertions.assertNotNull(table);
        Assertions.assertEquals(Arrays.asList("id", "name"), tableColumnNames(table));
        Assertions.assertEquals(Collections.singletonList("id"), table.primaryKeyColumnNames());
        Assertions.assertEquals("INT", table.columnWithName("id").typeName());
        Assertions.assertEquals("VARCHAR", table.columnWithName("name").typeName());
    }

    /**
     * Creates the fixture tables of the {@code DESC} schema-fallback cases in their own database of
     * the shared container, so the {@code shop} fixtures the other cases reset cannot interfere.
     */
    private void createDescFallbackFixture() throws SQLException {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(
                    String.format("CREATE DATABASE IF NOT EXISTS `%s`", DESC_FALLBACK_DATABASE));
            statement.execute(
                    String.format(
                            "DROP TABLE IF EXISTS `%s`.`%s`",
                            DESC_FALLBACK_DATABASE, DESC_NO_PK_TABLE));
            // No primary key at all: the DESC fallback DDL must not contain a PRIMARY KEY clause.
            statement.execute(
                    String.format(
                            "CREATE TABLE `%s`.`%s` (`id` INT NOT NULL, `name` VARCHAR(64))",
                            DESC_FALLBACK_DATABASE, DESC_NO_PK_TABLE));
            statement.execute(
                    String.format(
                            "DROP TABLE IF EXISTS `%s`.`%s`",
                            DESC_FALLBACK_DATABASE, DESC_PK_TABLE));
            // Control case: the PRIMARY KEY clause must still be generated for a primary key table.
            statement.execute(
                    String.format(
                            "CREATE TABLE `%s`.`%s` (`id` INT NOT NULL, `name` VARCHAR(64), PRIMARY KEY (`id`))",
                            DESC_FALLBACK_DATABASE, DESC_PK_TABLE));
        }
    }

    private TableId descFallbackTableId(String table) {
        return TableId.parse(DESC_FALLBACK_DATABASE + "." + table);
    }

    /**
     * Reads the schema of one fixture table through the {@code DESC} fallback, using the same MySQL
     * connection a job would open and the catalog table the snapshot reader would pass in.
     */
    private TableChanges.TableChange readTableSchemaByDesc(TableId tableId, boolean withPrimaryKey)
            throws Exception {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname(MYSQL_CONTAINER.getHost());
        factory.port(MYSQL_CONTAINER.getDatabasePort());
        factory.username(MYSQL_USER_NAME);
        factory.password(MYSQL_USER_PASSWORD);
        factory.databaseList(DESC_FALLBACK_DATABASE);
        factory.tableList(tableId.toString());
        MySqlSourceConfig sourceConfig = factory.create(0);

        Map<TableId, CatalogTable> tableMap = new HashMap<>();
        tableMap.put(tableId, descFallbackCatalogTable(tableId, withPrimaryKey));

        MySqlSchema mySqlSchema = new MySqlSchema(sourceConfig, false, tableMap);
        JdbcConnection jdbcConnection =
                MySqlConnectionUtils.createMySqlConnection(sourceConfig.getDbzConfiguration())
                        .connect();
        try {
            return mySqlSchema.readTableSchemaByDesc(jdbcConnection, tableId);
        } finally {
            try {
                jdbcConnection.close();
            } finally {
                mySqlSchema.close();
            }
        }
    }

    /** Builds the catalog table the snapshot reader would use for one of the fixture tables. */
    private CatalogTable descFallbackCatalogTable(TableId tableId, boolean withPrimaryKey) {
        TableSchema.Builder builder =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("id")
                                        .dataType(BasicType.INT_TYPE)
                                        .nullable(false)
                                        .build())
                        .column(
                                PhysicalColumn.builder()
                                        .name("name")
                                        .dataType(BasicType.STRING_TYPE)
                                        .nullable(true)
                                        .build());
        if (withPrimaryKey) {
            builder.primaryKey(PrimaryKey.of("pk", Collections.singletonList("id")));
        }
        return CatalogTable.of(
                TableIdentifier.of("mysql", TablePath.of(tableId.catalog(), tableId.table())),
                builder.build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                null);
    }

    private List<String> tableColumnNames(Table table) {
        List<String> names = new ArrayList<>();
        for (Column column : table.columns()) {
            names.add(column.name());
        }
        return names;
    }

    // Asserts the sink row with the given id exists and its name matches expectedName.
    private void assertSinkNameEquals(List<List<Object>> sinkRows, int id, Object expectedName) {
        Optional<List<Object>> row =
                sinkRows.stream().filter(r -> ((Number) r.get(0)).intValue() == id).findFirst();
        Assertions.assertTrue(row.isPresent(), "expected sink row with id=" + id);
        Assertions.assertEquals(
                expectedName,
                row.get().get(1),
                "updated value must propagate to the sink for id=" + id);
    }

    /**
     * Checks whether a column remains present in the sink schema after filtered schema evolution.
     */
    private boolean columnExists(String database, String table, String column) {
        return query(String.format(DESC, database, table)).stream()
                .anyMatch(row -> column.equalsIgnoreCase(String.valueOf(row.get(0))));
    }

    private void assertSchemaEvolution(
            TestContainer container, String database, String sourceTable, String sinkTable) {
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertTableDataEqualsBySourceColumnOrder(
                                        database, sourceTable, sinkTable, null));

        // case1 add columns with cdc data at same time
        waitForIncrementalRead(container, database + "." + sourceTable);
        shopDatabase.setTemplateName("add_columns").createAndInitialize();
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertSchemaDescriptionEqualsIgnoringColumnOrder(
                                        database, sourceTable, sinkTable));
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            assertTableDataEqualsBySourceColumnOrder(
                                    database, sourceTable, sinkTable, "id >= 128");

                            Assertions.assertIterableEquals(
                                    query(String.format(PROJECTION_QUERY, database, sourceTable)),
                                    query(String.format(PROJECTION_QUERY, database, sinkTable)));

                            // The default value of add_column4 is current_timestamp()，so the
                            // history data of sink table with this column may be different from the
                            // source table because delay of apply schema change.
                            String query =
                                    String.format(
                                            "SELECT t1.id AS table1_id, t1.add_column4 AS table1_timestamp, "
                                                    + "t2.id AS table2_id, t2.add_column4 AS table2_timestamp, "
                                                    + "ABS(TIMESTAMPDIFF(SECOND, t1.add_column4, t2.add_column4)) AS time_diff "
                                                    + "FROM %s.%s t1 "
                                                    + "INNER JOIN %s.%s t2 ON t1.id = t2.id",
                                            database, sourceTable, database, sinkTable);
                            try (Connection jdbcConnection = getJdbcConnection();
                                    Statement statement = jdbcConnection.createStatement();
                                    ResultSet resultSet = statement.executeQuery(query); ) {
                                while (resultSet.next()) {
                                    int timeDiff = resultSet.getInt("time_diff");
                                    Assertions.assertTrue(
                                            timeDiff <= MAX_TIMESTAMP_DRIFT_SECONDS,
                                            "Time difference exceeds "
                                                    + MAX_TIMESTAMP_DRIFT_SECONDS
                                                    + " seconds: "
                                                    + timeDiff
                                                    + " seconds");
                                }
                            }
                        });

        // case2 drop columns with cdc data at same time
        assertCaseByDdlName("drop_columns", database, sourceTable, sinkTable);

        // case3 change column name with cdc data at same time
        assertCaseByDdlName("change_columns", database, sourceTable, sinkTable);

        // case4 modify column data type with cdc data at same time
        assertCaseByDdlName("modify_columns", database, sourceTable, sinkTable);

        // case5 comment changes with cdc data at same time
        assertCaseByDdlName("comment_changes", database, sourceTable, sinkTable);
        assertSourceTableComment(
                database, sourceTable, "Updated product catalog with sports equipment");
    }

    private void assertCaseByDdlName(
            String drop_columns, String database, String sourceTable, String sinkTable) {
        shopDatabase.setTemplateName(drop_columns).createAndInitialize();
        assertTableStructureAndData(database, sourceTable, sinkTable);
    }

    private void assertSchemaEvolutionForAddColumns(
            TestContainer container, String database, String sourceTable, String sinkTable) {
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertTableDataEqualsBySourceColumnOrder(
                                        database, sourceTable, sinkTable, null));

        // case1 add columns with cdc data at same time
        waitForIncrementalRead(container, database + "." + sourceTable);
        shopDatabase.setTemplateName("add_columns").createAndInitialize();
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertSchemaDescriptionEqualsIgnoringColumnOrder(
                                        database, sourceTable, sinkTable));
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            assertTableDataEqualsBySourceColumnOrder(
                                    database, sourceTable, sinkTable, "id >= 128");

                            Assertions.assertIterableEquals(
                                    query(String.format(PROJECTION_QUERY, database, sourceTable)),
                                    query(String.format(PROJECTION_QUERY, database, sinkTable)));

                            // The default value of add_column4 is current_timestamp()，so the
                            // history data of sink table with this column may be different from the
                            // source table because delay of apply schema change.
                            String query =
                                    String.format(
                                            "SELECT t1.id AS table1_id, t1.add_column4 AS table1_timestamp, "
                                                    + "t2.id AS table2_id, t2.add_column4 AS table2_timestamp, "
                                                    + "ABS(TIMESTAMPDIFF(SECOND, t1.add_column4, t2.add_column4)) AS time_diff "
                                                    + "FROM %s.%s t1 "
                                                    + "INNER JOIN %s.%s t2 ON t1.id = t2.id",
                                            database, sourceTable, database, sinkTable);
                            try (Connection jdbcConnection = getJdbcConnection();
                                    Statement statement = jdbcConnection.createStatement();
                                    ResultSet resultSet = statement.executeQuery(query); ) {
                                while (resultSet.next()) {
                                    int timeDiff = resultSet.getInt("time_diff");
                                    Assertions.assertTrue(
                                            timeDiff <= MAX_TIMESTAMP_DRIFT_SECONDS,
                                            "Time difference exceeds "
                                                    + MAX_TIMESTAMP_DRIFT_SECONDS
                                                    + " seconds: "
                                                    + timeDiff
                                                    + " seconds");
                                }
                            }
                        });
    }

    private void assertTableStructureAndData(
            String database, String sourceTable, String sinkTable) {
        assertTableStructureAndData(
                database, sourceTable, database, sinkTable, DEFAULT_TABLE_SYNC_TIMEOUT_MS);
    }

    /** Waits until the sink table matches the source table for both structure and data. */
    private void assertTableStructureAndData(
            String sourceDatabase, String sourceTable, String sinkDatabase, String sinkTable) {
        assertTableStructureAndData(
                sourceDatabase,
                sourceTable,
                sinkDatabase,
                sinkTable,
                DEFAULT_TABLE_SYNC_TIMEOUT_MS);
    }

    /**
     * Waits until the sink table matches the source table for both structure and data with a
     * scenario-specific timeout. Larger multi-table snapshots can need a longer warm-up window
     * before the first rows arrive in CI.
     */
    private void assertTableStructureAndData(
            String sourceDatabase,
            String sourceTable,
            String sinkDatabase,
            String sinkTable,
            long timeoutMs) {
        await().atMost(timeoutMs, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertSchemaDescriptionEqualsIgnoringColumnOrder(
                                        sourceDatabase, sourceTable, sinkDatabase, sinkTable));
        await().atMost(timeoutMs, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertTableDataEqualsBySourceColumnOrder(
                                        sourceDatabase,
                                        sourceTable,
                                        sinkDatabase,
                                        sinkTable,
                                        null));
    }

    /**
     * Waits until the CDC reader has switched to binlog consumption before the test emits DDL.
     * Otherwise schema-change statements can be produced while the job is still finishing the
     * snapshot phase, which makes slow environments miss the intended event ordering.
     */
    private void waitForIncrementalRead(TestContainer container, String... capturedTables) {
        waitForIncrementalRead(container, DEFAULT_TABLE_SYNC_TIMEOUT_MS, capturedTables);
    }

    /**
     * Waits until the CDC reader has switched to binlog consumption with a scenario-specific
     * timeout. Multi-database snapshot jobs can spend noticeably longer in initial split discovery
     * before the incremental-reader marker appears.
     */
    private void waitForIncrementalRead(
            TestContainer container, long timeoutMs, String... capturedTables) {
        await().atMost(timeoutMs, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            String serverLogs = container.getServerLogs();
                            Assertions.assertTrue(
                                    serverLogs.contains(INCREMENTAL_READ_MARKER),
                                    "Incremental reader has not started yet");
                            for (String capturedTable : capturedTables) {
                                Assertions.assertTrue(
                                        serverLogs.contains(capturedTable),
                                        "Incremental reader has not started for "
                                                + capturedTable
                                                + "\nCurrent logs:\n"
                                                + serverLogs);
                            }
                        });
    }

    /** Executes a fixed SQL template that prepares or mutates multiple databases in one step. */
    private void executeSqlTemplate(String templateName) {
        String ddlFile = String.format("ddl/%s.sql", templateName);
        URL ddlTemplate = MysqlCDCWithSchemaChangeIT.class.getClassLoader().getResource(ddlFile);
        Assertions.assertNotNull(ddlTemplate, "Cannot locate " + ddlFile);
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            for (String sql : loadSqlStatements(ddlTemplate)) {
                statement.execute(sql);
                log.info(sql);
            }
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Converts a classpath SQL template into executable statements while preserving custom
     * delimiters.
     */
    private List<String> loadSqlStatements(URL ddlTemplate) throws Exception {
        return Arrays.stream(
                        Files.readAllLines(Paths.get(ddlTemplate.toURI())).stream()
                                .map(String::trim)
                                .filter(line -> !line.startsWith("--") && !line.isEmpty())
                                .map(this::stripInlineComment)
                                .collect(Collectors.joining("\n"))
                                .split(";"))
                .map(sql -> sql.replace("$$", ";"))
                .map(String::trim)
                .filter(sql -> !sql.isEmpty())
                .collect(Collectors.toList());
    }

    /**
     * Removes end-of-line SQL comments so that the template executor can split statements safely.
     */
    private String stripInlineComment(String sql) {
        Matcher matcher = INLINE_SQL_COMMENT_PATTERN.matcher(sql);
        return matcher.matches() ? matcher.group(1).trim() : sql;
    }

    /**
     * Zeta can apply equivalent schema changes with a different physical column placement, so we
     * compare DESCRIBE output by column name rather than raw row order.
     */
    private void assertSchemaDescriptionEqualsIgnoringColumnOrder(
            String database, String sourceTable, String sinkTable) {
        assertSchemaDescriptionEqualsIgnoringColumnOrder(
                database, sourceTable, database, sinkTable);
    }

    /**
     * Compares source and sink schemas across databases without depending on physical column
     * placement.
     */
    private void assertSchemaDescriptionEqualsIgnoringColumnOrder(
            String sourceDatabase, String sourceTable, String sinkDatabase, String sinkTable) {
        Assertions.assertIterableEquals(
                normalizeDescRows(query(String.format(DESC, sourceDatabase, sourceTable))),
                normalizeDescRows(query(String.format(DESC, sinkDatabase, sinkTable))));
    }

    /**
     * Reads the sink using the source column order so data assertions remain stable when sink DDL
     * keeps the same columns but materializes them in a different physical order.
     */
    private void assertTableDataEqualsBySourceColumnOrder(
            String database, String sourceTable, String sinkTable, String whereClause) {
        assertTableDataEqualsBySourceColumnOrder(
                database, sourceTable, database, sinkTable, whereClause);
    }

    /**
     * Compares source and sink rows across databases using the source schema's semantic column
     * order.
     */
    private void assertTableDataEqualsBySourceColumnOrder(
            String sourceDatabase,
            String sourceTable,
            String sinkDatabase,
            String sinkTable,
            String whereClause) {
        List<String> sourceColumns = getColumnNames(sourceDatabase, sourceTable);
        Assertions.assertIterableEquals(
                query(
                        buildOrderedProjectionQuery(
                                sourceDatabase, sourceTable, sourceColumns, whereClause)),
                query(
                        buildOrderedProjectionQuery(
                                sinkDatabase, sinkTable, sourceColumns, whereClause)));
    }

    /**
     * Returns source column names from DESCRIBE so later projections follow the semantic schema
     * instead of the sink's physical column order.
     */
    private List<String> getColumnNames(String database, String table) {
        List<String> columnNames = new ArrayList<>();
        for (List<Object> row : query(String.format(DESC, database, table))) {
            columnNames.add(String.valueOf(row.get(0)));
        }
        return columnNames;
    }

    /** Builds an explicit projection to avoid relying on engine-specific physical column order. */
    private String buildOrderedProjectionQuery(
            String database, String table, List<String> columns, String whereClause) {
        StringBuilder queryBuilder =
                new StringBuilder("select ")
                        .append(
                                columns.stream()
                                        .map(this::quoteIdentifier)
                                        .collect(Collectors.joining(",")))
                        .append(" from ")
                        .append(quoteIdentifier(database))
                        .append(".")
                        .append(quoteIdentifier(table));
        if (whereClause != null && !whereClause.isEmpty()) {
            queryBuilder.append(" where ").append(whereClause);
        }
        return queryBuilder.append(" order by id").toString();
    }

    /** Quotes SQL identifiers used in generated verification queries. */
    private String quoteIdentifier(String identifier) {
        return "`" + identifier + "`";
    }

    /** Sorts DESCRIBE rows by column name so equivalent schemas compare deterministically. */
    private List<List<Object>> normalizeDescRows(List<List<Object>> descRows) {
        List<List<Object>> normalizedRows = new ArrayList<>(descRows);
        normalizedRows.sort(Comparator.comparing(row -> String.valueOf(row.get(0))));
        return normalizedRows;
    }

    private Connection getJdbcConnection() throws SQLException {
        return DriverManager.getConnection(
                MYSQL_CONTAINER.getJdbcUrl(),
                MYSQL_CONTAINER.getUsername(),
                MYSQL_CONTAINER.getPassword());
    }

    @BeforeAll
    @Override
    public void startUp() {
        log.info("The second stage: Starting Mysql containers...");
        Startables.deepStart(Stream.of(MYSQL_CONTAINER)).join();
        log.info("Mysql Containers are started");
        shopDatabase.createAndInitialize();
        log.info("Mysql ddl execution is complete");
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (MYSQL_CONTAINER != null) {
            MYSQL_CONTAINER.close();
        }
    }

    /**
     * Asserts that the given source table's TABLE_COMMENT in {@code information_schema.TABLES}
     * matches {@code expectedComment}. This check is performed directly against the source MySQL
     * instance; it is intentionally not compared with the sink because the JDBC sink treats comment
     * events as no-ops.
     */
    private void assertSourceTableComment(String database, String table, String expectedComment) {
        String sql =
                String.format(
                        "SELECT TABLE_COMMENT FROM information_schema.TABLES"
                                + " WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s'",
                        database, table);
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery(sql)) {
            Assertions.assertTrue(rs.next(), "Table " + table + " not found in information_schema");
            Assertions.assertEquals(
                    expectedComment,
                    rs.getString("TABLE_COMMENT"),
                    "Source table comment should have been updated by the ALTER TABLE COMMENT DDL");
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private List<List<Object>> query(String sql) {
        try (Connection connection = getJdbcConnection()) {
            ResultSet resultSet = connection.createStatement().executeQuery(sql);
            List<List<Object>> result = new ArrayList<>();
            int columnCount = resultSet.getMetaData().getColumnCount();
            while (resultSet.next()) {
                ArrayList<Object> objects = new ArrayList<>();
                for (int i = 1; i <= columnCount; i++) {
                    objects.add(resultSet.getObject(i));
                }
                log.debug(String.format("Print MySQL-CDC query, sql: %s, data: %s", sql, objects));
                result.add(objects);
            }
            return result;
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Asserts that the source and the sink define the column identically. Reading {@code
     * information_schema.COLUMNS.COLUMN_TYPE} keeps the failure message focused on the
     * reconstructed type expression, which is what the sink writes into the statements it executes.
     */
    private void assertColumnTypeEquals(String sourceTable, String sinkTable, String columnName) {
        Assertions.assertEquals(
                queryColumnType(MYSQL_DATABASE, sourceTable, columnName),
                queryColumnType(MYSQL_DATABASE, sinkTable, columnName),
                "Column definition of " + columnName + " differs between source and sink");
    }

    /** Reads the full type expression of one column from {@code information_schema}. */
    private String queryColumnType(String database, String table, String columnName) {
        List<List<Object>> rows =
                query(
                        String.format(
                                "SELECT COLUMN_TYPE FROM information_schema.COLUMNS"
                                        + " WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s'"
                                        + " AND COLUMN_NAME = '%s'",
                                database, table, columnName));
        Assertions.assertEquals(
                1,
                rows.size(),
                "Cannot read "
                        + database
                        + "."
                        + table
                        + "."
                        + columnName
                        + " from information_schema");
        return String.valueOf(rows.get(0).get(0));
    }
}
