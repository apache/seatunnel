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

package org.apache.seatunnel.e2e.connector.starrocks;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlContainer;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlVersion;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.UniqueDatabase;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.SinkConfig;
import org.apache.seatunnel.connectors.seatunnel.starrocks.sink.StarRocksSink;
import org.apache.seatunnel.connectors.seatunnel.starrocks.sink.StarRocksSinkWriter;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;
import static org.awaitility.Awaitility.given;
import static org.mockito.Mockito.mock;

@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK},
        disabledReason =
                "Currently SPARK do not support cdc. In addition, currently only the zeta engine supports schema evolution for pr https://github.com/apache/seatunnel/pull/5125.")
public class StarRocksSchemaChangeIT extends TestSuiteBase implements TestResource {
    private static final String DATABASE = "shop";
    private static final String SOURCE_TABLE = "products";
    private static final String MYSQL_HOST = "mysql_cdc_e2e";
    private static final String MYSQL_USER_NAME = "mysqluser";
    private static final String MYSQL_USER_PASSWORD = "mysqlpw";

    private static final String DOCKER_IMAGE = "starrocks/allin1-ubuntu:3.3.4";
    private static final String DRIVER_CLASS = "com.mysql.cj.jdbc.Driver";
    private static final String HOST = "starrocks_cdc_e2e";
    private static final int SR_PROXY_PORT = 8080;
    private static final int QUERY_PORT = 9030;
    private static final int HTTP_PORT = 8030;
    private static final int BE_HTTP_PORT = 8040;
    private static final String USERNAME = "root";
    private static final String PASSWORD = "";
    private static final String SINK_TABLE = "products";
    private static final String CREATE_DATABASE = "CREATE DATABASE IF NOT EXISTS " + DATABASE;

    private Connection starRocksConnection;
    private Connection mysqlConnection;
    private GenericContainer<?> starRocksServer;

    public static final DateTimeFormatter DATE_TIME_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private static final String QUERY = "select * from %s.%s order by id";
    private static final String QUERY_COLUMNS =
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s' ORDER by COLUMN_NAME;";
    private static final String PROJECTION_QUERY =
            "select id,name,description,weight,add_column1,add_column2,add_column3 from %s.%s order by id;";

    private static final MySqlContainer MYSQL_CONTAINER = createMySqlContainer(MySqlVersion.V8_0);

    private final UniqueDatabase shopDatabase =
            new UniqueDatabase(MYSQL_CONTAINER, DATABASE, "mysqluser", "mysqlpw", DATABASE);

    @TestContainerExtension
    private final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.of(com.mysql.cj.jdbc.Driver.class)
                            .copyTo(
                                    container,
                                    "/tmp/seatunnel/plugins/Jdbc/lib",
                                    "mysql-connector-java.jar");

    private static MySqlContainer createMySqlContainer(MySqlVersion version) {
        return new MySqlContainer(version)
                .withConfigurationOverride("docker/server-gtids/my.cnf")
                .withSetupSQL("docker/setup.sql")
                .withNetwork(NETWORK)
                .withNetworkAliases(MYSQL_HOST)
                .withDatabaseName(DATABASE)
                .withUsername(MYSQL_USER_NAME)
                .withPassword(MYSQL_USER_PASSWORD)
                .withLogConsumer(
                        new Slf4jLogConsumer(DockerLoggerFactory.getLogger("mysql-docker-image")));
    }

    private void initializeJdbcConnection() throws Exception {
        Class.forName(DRIVER_CLASS);
        starRocksConnection =
                DriverManager.getConnection(
                        String.format(
                                "jdbc:mysql://%s:%s",
                                starRocksServer.getHost(),
                                starRocksServer.getMappedPort(QUERY_PORT)),
                        USERNAME,
                        PASSWORD);
    }

    private void initializeStarRocksServer() {
        starRocksServer =
                new GenericContainer<>(DOCKER_IMAGE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(HOST)
                        .withExposedPorts(QUERY_PORT, HTTP_PORT, BE_HTTP_PORT)
                        .withLogConsumer(
                                new Slf4jLogConsumer(DockerLoggerFactory.getLogger(DOCKER_IMAGE)));
        Startables.deepStart(Stream.of(starRocksServer)).join();
        log.info("StarRocks container started");
        // wait for starrocks fully start
        given().ignoreExceptions()
                .await()
                .atMost(360, TimeUnit.SECONDS)
                .untilAsserted(this::initializeJdbcConnection);
    }

    private CatalogTable createDuplicateKeyTable(String table) throws SQLException {
        String qualifiedTable = DATABASE + "." + table;
        try (Statement statement = starRocksConnection.createStatement()) {
            statement.execute(
                    "CREATE TABLE "
                            + qualifiedTable
                            + " (id INT NOT NULL, quantity INT NOT NULL)"
                            + " DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1"
                            + " PROPERTIES (\"replication_num\" = \"1\")");
        }

        TablePath tablePath = TablePath.of(DATABASE, table);
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.INT_TYPE, (Long) null, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "quantity",
                                        BasicType.INT_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        null))
                        .build();
        return CatalogTable.of(
                TableIdentifier.of("starrocks", tablePath),
                schema,
                Collections.emptyMap(),
                Collections.emptyList(),
                "");
    }

    private SinkConfig sinkConfig(String table, String format, boolean enable2pc) {
        SinkConfig config =
                SinkConfig.of(
                        ReadonlyConfig.fromMap(
                                Map.of(
                                        "nodeUrls",
                                        Collections.singletonList(
                                                starRocksServer.getHost()
                                                        + ":"
                                                        + starRocksServer.getMappedPort(
                                                                BE_HTTP_PORT)),
                                        "base-url",
                                        "jdbc:mysql://"
                                                + starRocksServer.getHost()
                                                + ":"
                                                + starRocksServer.getMappedPort(QUERY_PORT),
                                        "database",
                                        DATABASE,
                                        "table",
                                        table,
                                        "username",
                                        USERNAME,
                                        "password",
                                        PASSWORD,
                                        "batch_max_rows",
                                        enable2pc ? 1 : 10,
                                        "batch_max_bytes",
                                        1048576L,
                                        "starrocks.config.format",
                                        format,
                                        "sink.enable-2pc",
                                        enable2pc)));
        Assertions.assertEquals(format, config.getLoadFormat().name());
        return config;
    }

    @ParameterizedTest
    @ValueSource(strings = {"JSON", "CSV"})
    public void restoresPreparedCheckpointExactlyOnce(String format) throws Exception {
        String table = "checkpoint_recovery_" + format;
        String select = String.format(QUERY, DATABASE, table);
        CatalogTable catalogTable = createDuplicateKeyTable(table);
        SinkConfig config = sinkConfig(table, format, true);
        StarRocksSink sink = new StarRocksSink(config, catalogTable, Collections.emptyMap());
        Serializer<String> labels = sink.getCommitInfoSerializer().get();
        Serializer<String[]> checkpoints = sink.getAggregatedCommitInfoSerializer().get();
        byte[] prepared;
        String secondLabel;
        StarRocksSinkWriter writer = sink.createWriter(mock(SinkWriter.Context.class));
        try (AutoCloseable closeWriter = writer::close) {
            writer.write(new SeaTunnelRow(new Object[] {1, 10}));
            writer.write(new SeaTunnelRow(new Object[] {2, 20}));
            Assertions.assertTrue(query(select, starRocksConnection).isEmpty());
            prepared = labels.serialize(writer.prepareCommit(1L).get());
            Assertions.assertTrue(query(select, starRocksConnection).isEmpty());

            writer.write(new SeaTunnelRow(new Object[] {3, 30}));
            secondLabel = writer.prepareCommit(2L).get();
        }

        // The FE redirects writes to a Docker-internal BE address. Use the mapped BE for writes
        // and the mapped FE for committing prepared transactions.
        String fe = starRocksServer.getHost() + ":" + starRocksServer.getMappedPort(HTTP_PORT);
        config.setNodeUrls(Collections.singletonList(fe));
        SinkAggregatedCommitter<String, String[]> committer =
                sink.createAggregatedCommitter().get();
        byte[] checkpoint;
        try (AutoCloseable closeCommitter = committer::close) {
            committer.init();
            String label = labels.deserialize(prepared);
            checkpoint = checkpoints.serialize(committer.combine(Collections.singletonList(label)));
        }
        Assertions.assertTrue(query(select, starRocksConnection).isEmpty());

        SinkAggregatedCommitter<String, String[]> restored = sink.createAggregatedCommitter().get();
        try (AutoCloseable closeCommitter = restored::close) {
            restored.init();
            List<String[]> pending = Collections.singletonList(checkpoints.deserialize(checkpoint));
            Assertions.assertTrue(restored.restoreCommit(pending).isEmpty());
            List<List<Object>> expected = Arrays.asList(Arrays.asList(1, 10), Arrays.asList(2, 20));
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            expected, query(select, starRocksConnection)));
            Assertions.assertTrue(restored.commit(pending).isEmpty());

            String[] second = restored.combine(Collections.singletonList(secondLabel));
            List<String[]> aborted = Collections.singletonList(second);
            restored.abort(aborted);
            Assertions.assertThrows(IOException.class, () -> restored.commit(aborted));
            Assertions.assertEquals(expected, query(select, starRocksConnection));
        }
    }

    @Test
    public void flushesRowsBufferedBelowBatchThresholdBeforeSchemaChange() throws Exception {
        String table = "schema_change_buffered_rows";
        String qualifiedTable = DATABASE + "." + table;
        CatalogTable catalogTable = createDuplicateKeyTable(table);
        TablePath tablePath = catalogTable.getTablePath();
        TableSchema schema = catalogTable.getTableSchema();
        SinkConfig config = sinkConfig(table, "JSON", false);
        String select = "SELECT id, quantity, note FROM " + qualifiedTable + " ORDER BY id";
        List<List<Object>> beforeChange =
                Arrays.asList(Arrays.asList(1, 10, null), Arrays.asList(2, 20, null));

        // No engine callback runs between these writes and the DDL. The real writer must flush
        // them.
        StarRocksSinkWriter writer =
                new StarRocksSinkWriter(mock(SinkWriter.Context.class), config, schema, tablePath);
        try (AutoCloseable closeWriter = writer::close) {
            writer.write(new SeaTunnelRow(new Object[] {1, 10}));
            writer.write(new SeaTunnelRow(new Object[] {2, 20}));
            Assertions.assertTrue(
                    query("SELECT id FROM " + qualifiedTable, starRocksConnection).isEmpty(),
                    "The old rows must still be buffered when the schema changes");

            writer.applySchemaChange(
                    AlterTableAddColumnEvent.add(
                            TableIdentifier.of("starrocks", tablePath),
                            PhysicalColumn.of(
                                    "note", BasicType.STRING_TYPE, 64L, true, null, null)));
            await().ignoreExceptions()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            beforeChange, query(select, starRocksConnection)));

            writer.write(new SeaTunnelRow(new Object[] {3, 30, "new schema"}));
            writer.prepareCommit();
        }

        List<List<Object>> expected = new ArrayList<>(beforeChange);
        expected.add(Arrays.asList(3, 30, "new schema"));
        await().ignoreExceptions()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected, query(select, starRocksConnection)));
    }

    @TestTemplate
    public void testStarRocksSinkWithSchemaEvolutionCase(TestContainer container)
            throws InterruptedException, IOException, SQLException {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String jobConfigFile = "/mysqlcdc_to_starrocks_with_schema_change.conf";
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });
        TimeUnit.SECONDS.sleep(20);

        // verify multi table sink
        verifyDataConsistency("orders");
        verifyDataConsistency("customers");

        // waiting for case1 completed
        assertSchemaEvolutionForAddColumns(
                DATABASE, SOURCE_TABLE, SINK_TABLE, mysqlConnection, starRocksConnection);

        assertSchemaEvolutionForDropColumns(
                DATABASE, SOURCE_TABLE, SINK_TABLE, mysqlConnection, starRocksConnection);

        insertNewDataIntoMySQL();
        insertNewDataIntoMySQL();
        // verify incremental
        verifyDataConsistency("orders");

        // savepoint 1
        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());
        insertNewDataIntoMySQL();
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
        assertTableStructureAndData(
                DATABASE, SOURCE_TABLE, SINK_TABLE, mysqlConnection, starRocksConnection);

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
        assertTableStructureAndData(
                DATABASE, SOURCE_TABLE, SINK_TABLE, mysqlConnection, starRocksConnection);
        insertNewDataIntoMySQL();
        // verify restore
        verifyDataConsistency("orders");
    }

    private void insertNewDataIntoMySQL() throws SQLException {
        mysqlConnection
                .createStatement()
                .execute(
                        "INSERT INTO orders (id, customer_id, order_date, total_amount, status) "
                                + "VALUES (null, 1, '2025-01-04 13:00:00', 498.99, 'pending')");
    }

    private void verifyDataConsistency(String tableName) {
        await().atMost(10000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(QUERY, DATABASE, tableName),
                                                mysqlConnection),
                                        query(
                                                String.format(QUERY, DATABASE, tableName),
                                                starRocksConnection)));
    }

    private void assertSchemaEvolutionForAddColumns(
            String database,
            String sourceTable,
            String sinkTable,
            Connection sourceConnection,
            Connection sinkConnection) {
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(QUERY, database, sourceTable),
                                                sourceConnection),
                                        query(
                                                String.format(QUERY, database, sinkTable),
                                                sinkConnection)));

        // case1 add columns with cdc data at same time
        shopDatabase.setTemplateName("add_columns").createAndInitialize();
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(QUERY_COLUMNS, database, sourceTable),
                                                sourceConnection),
                                        query(
                                                String.format(QUERY_COLUMNS, database, sinkTable),
                                                sinkConnection)));
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    query(
                                            String.format(
                                                    QUERY.replaceAll(
                                                            "order by id",
                                                            "where id >= 128 order by id"),
                                                    database,
                                                    sourceTable),
                                            sourceConnection),
                                    query(
                                            String.format(
                                                    QUERY.replaceAll(
                                                            "order by id",
                                                            "where id >= 128 order by id"),
                                                    database,
                                                    sinkTable),
                                            sinkConnection));
                        });

        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    query(
                                            String.format(PROJECTION_QUERY, database, sourceTable),
                                            sourceConnection),
                                    query(
                                            String.format(PROJECTION_QUERY, database, sinkTable),
                                            sinkConnection));
                        });
    }

    private void assertSchemaEvolutionForDropColumns(
            String database,
            String sourceTable,
            String sinkTable,
            Connection sourceConnection,
            Connection sinkConnection) {

        // case1 add columns with cdc data at same time
        shopDatabase.setTemplateName("drop_columns_validate_schema").createAndInitialize();
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(QUERY_COLUMNS, database, sourceTable),
                                                sourceConnection),
                                        query(
                                                String.format(QUERY_COLUMNS, database, sinkTable),
                                                sinkConnection)));
    }

    private void assertTableStructureAndData(
            String database,
            String sourceTable,
            String sinkTable,
            Connection sourceConnection,
            Connection sinkConnection) {
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(QUERY_COLUMNS, database, sourceTable),
                                                sourceConnection),
                                        query(
                                                String.format(QUERY_COLUMNS, database, sinkTable),
                                                sinkConnection)));
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(QUERY, database, sourceTable),
                                                sourceConnection),
                                        query(
                                                String.format(QUERY, database, sinkTable),
                                                sinkConnection)));
    }

    private Connection getMysqlJdbcConnection() throws SQLException {
        return DriverManager.getConnection(
                MYSQL_CONTAINER.getJdbcUrl(),
                MYSQL_CONTAINER.getUsername(),
                MYSQL_CONTAINER.getPassword());
    }

    @BeforeAll
    @Override
    public void startUp() throws SQLException {
        initializeStarRocksServer();
        log.info("The second stage: Starting Mysql containers...");
        Startables.deepStart(Stream.of(MYSQL_CONTAINER)).join();
        log.info("Mysql Containers are started");
        shopDatabase.createAndInitialize();
        log.info("Mysql ddl execution is complete");
        initializeJdbcTable();
        mysqlConnection = getMysqlJdbcConnection();
    }

    @AfterAll
    @Override
    public void tearDown() throws SQLException {
        if (MYSQL_CONTAINER != null) {
            MYSQL_CONTAINER.close();
        }
        if (starRocksServer != null) {
            starRocksServer.close();
        }
        if (starRocksConnection != null) {
            starRocksConnection.close();
        }
        if (mysqlConnection != null) {
            mysqlConnection.close();
        }
    }

    private void initializeJdbcTable() {
        try (Statement statement = starRocksConnection.createStatement()) {
            // create databases
            statement.execute(CREATE_DATABASE);
        } catch (SQLException e) {
            throw new RuntimeException("Initializing table failed!", e);
        }
    }

    private List<List<Object>> query(String sql, Connection connection) {
        try (Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery(sql)) {
            List<List<Object>> result = new ArrayList<>();
            int columnCount = resultSet.getMetaData().getColumnCount();
            while (resultSet.next()) {
                ArrayList<Object> objects = new ArrayList<>();
                for (int i = 1; i <= columnCount; i++) {
                    Object obj = resultSet.getObject(i);
                    if (obj instanceof Timestamp) {
                        objects.add(
                                ((Timestamp) obj).toLocalDateTime().format(DATE_TIME_FORMATTER));
                    } else if (obj instanceof LocalDateTime) {
                        objects.add(((LocalDateTime) obj).format(DATE_TIME_FORMATTER));
                    } else if (obj instanceof OffsetDateTime) {
                        // TIMESTAMP_TZ (LTZ) → normalize to wall-clock string for comparison
                        objects.add(
                                ((OffsetDateTime) obj)
                                        .toLocalDateTime()
                                        .format(DATE_TIME_FORMATTER));
                    } else {
                        objects.add(obj);
                    }
                }
                log.debug(String.format("Print query, sql: %s, data: %s", sql, objects));
                result.add(objects);
            }
            return result;
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }
}
