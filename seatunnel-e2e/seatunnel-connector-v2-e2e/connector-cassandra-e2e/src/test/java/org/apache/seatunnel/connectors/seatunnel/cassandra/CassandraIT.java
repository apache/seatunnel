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

package org.apache.seatunnel.connectors.seatunnel.cassandra;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.cassandra.client.CassandraClient;
import org.apache.seatunnel.connectors.seatunnel.cassandra.source.CassandraSourceFactory;
import org.apache.seatunnel.connectors.seatunnel.cassandra.util.TypeConvertUtil;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.AbstractTestContainer;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testcontainers.containers.CassandraContainer;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.shaded.org.apache.commons.io.IOUtils;
import org.testcontainers.shaded.org.apache.commons.lang3.tuple.Pair;
import org.testcontainers.utility.DockerLoggerFactory;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.CqlSessionBuilder;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.session.Request;
import com.datastax.oss.driver.api.core.tracker.RequestTracker;
import com.datastax.oss.driver.api.core.uuid.Uuids;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
public class CassandraIT extends TestSuiteBase implements TestResource {
    private static final String CASSANDRA_DOCKER_IMAGE = "cassandra:4.1.1";
    private static final String HOST = "cassandra";
    private static final Integer PORT = 9042;
    private static final String INIT_CASSANDRA_PATH = "/init/cassandra_init.conf";
    private static final String CASSANDRA_JOB_CONFIG = "/cassandra_to_cassandra.conf";
    private static final String CASSANDRA_MULTI_TABLE_JOB_CONFIG =
            "/cassandra_multitable_source.conf";
    private static final String NULL_PRIMARY_KEY_JOB_CONFIG =
            "/fake_null_primary_key_to_cassandra.conf";
    private static final String OVERSIZED_ROW_JOB_CONFIG = "/fake_oversized_row_to_cassandra.conf";
    private static final String CASSANDRA_DRIVER_CONFIG = "/application.conf";
    private static final String DATACENTER = "datacenter1";
    private static final String KEYSPACE = "test";
    private static final String SOURCE_TABLE = "source_table";
    private static final String SINK_TABLE = "sink_table";
    private static final String INSERT_CQL = "insert_cql";
    private static final String MT_SOURCE_TABLE_A = "mt_source_a";
    private static final String MT_SOURCE_TABLE_B = "mt_source_b";
    private static final String MT_SINK_TABLE = "mt_sink_table";

    private static final String REORDER_SOURCE_TABLE = "reorder_source";

    private static final String REORDER_SINK_TABLE = "reorder_sink";

    private static final String REORDER_JOB_CONFIG = "/cassandra_reordered_fields.conf";
    private static final String MT_INSERT_A = "mt_insert_a";
    private static final String MT_INSERT_B = "mt_insert_b";
    private static final int MT_ROWS_PER_TABLE = 5;
    private static final long NULL_CELLS_ROW_ID = -1L;
    private static final Pair<SeaTunnelRowType, List<SeaTunnelRow>> TEST_DATASET =
            generateTestDataSet();
    private Config config;
    private CassandraContainer<?> container;
    private CqlSession session;

    @Test
    public void testUnavailableBootstrapContactPoint() {
        String available = container.getHost() + ":" + container.getMappedPort(PORT);
        String unavailable = container.getHost() + ":1";
        for (String hosts :
                Arrays.asList(unavailable + "," + available, available + "," + unavailable)) {
            try (CqlSession connected =
                    CassandraClient.getCqlSessionBuilder(hosts, KEYSPACE, "", "", DATACENTER)
                            .build()) {
                Assertions.assertEquals(KEYSPACE, connected.getKeyspace().get().asInternal());
                Assertions.assertNotNull(
                        connected.execute("SELECT * FROM source_table LIMIT 1").one());
            }
        }
    }

    @Test
    public void testDryRunSchemaParity() throws Exception {
        CassandraSourceFactory factory = new CassandraSourceFactory();
        for (String query :
                Arrays.asList(
                        "SELECT * FROM source_table",
                        "SELECT c_bigint AS \"Alias\", c_text FROM source_table",
                        "SELECT count(*) AS total FROM source_table",
                        "SELECT * FROM source_table WHERE id = -1",
                        "SELECT toTimestamp(c_timeuuid) AS created FROM source_table")) {
            Map<String, Object> options = dryRunOptions();
            options.put("cql", query);
            TableSourceFactoryContext context =
                    new TableSourceFactoryContext(
                            ReadonlyConfig.fromMap(options), getClass().getClassLoader());
            List<CatalogTable> expected =
                    factory.createSource(context).createSource().getProducedCatalogTables();
            List<CatalogTable> actual = factory.inferSchemaForDryRun(context);
            Assertions.assertEquals(expected.size(), actual.size());
            Assertions.assertEquals(expected.get(0).getTableId(), actual.get(0).getTableId());
            Assertions.assertEquals(
                    expected.get(0).getSeaTunnelRowType(), actual.get(0).getSeaTunnelRowType());
            factory.validateConnectionForDryRun(context, actual);
        }
    }

    @Test
    public void testDryRunPreparesWithoutExecutingApplicationQueries() throws Exception {
        List<Request> requests = new CopyOnWriteArrayList<>();
        RequestTracker tracker =
                new RequestTracker() {
                    @Override
                    public void onSuccess(
                            Request request,
                            long latencyNanos,
                            DriverExecutionProfile profile,
                            Node node) {
                        requests.add(request);
                    }

                    @Override
                    public void close() {}
                };
        // The driver tracks executed CQL, not PREPARE requests. Establish a positive control.
        try (CqlSession control = trackingSessionBuilder(tracker).build()) {
            control.execute("SELECT * FROM source_table LIMIT 1");
        }
        Assertions.assertFalse(requests.isEmpty());
        requests.clear();
        Map<String, Object> options = dryRunOptions();
        options.put("cql", "SELECT * FROM source_table");
        CqlSessionBuilder builder = trackingSessionBuilder(tracker);
        // Keep the real driver and server; inject only a request observer.
        try (MockedStatic<CassandraClient> client = Mockito.mockStatic(CassandraClient.class)) {
            client.when(
                            () ->
                                    CassandraClient.getCqlSessionBuilder(
                                            Mockito.anyString(),
                                            Mockito.anyString(),
                                            Mockito.any(),
                                            Mockito.any(),
                                            Mockito.anyString()))
                    .thenReturn(builder);
            Assertions.assertEquals(
                    1,
                    new CassandraSourceFactory()
                            .inferSchemaForDryRun(dryRunContext(options))
                            .size());
        }
        Assertions.assertTrue(requests.isEmpty());
    }

    private CqlSessionBuilder trackingSessionBuilder(RequestTracker tracker) {
        return CqlSession.builder()
                .addContactPoint(
                        new InetSocketAddress(container.getHost(), container.getMappedPort(PORT)))
                .withKeyspace(KEYSPACE)
                .withLocalDatacenter(DATACENTER)
                .withRequestTracker(tracker);
    }

    @Test
    public void testDryRunMultipleTables() throws Exception {
        Map<String, Object> options = dryRunOptions();
        options.put(
                "tables_configs",
                Arrays.asList(
                        Collections.singletonMap("cql", "SELECT * FROM " + MT_SOURCE_TABLE_A),
                        Collections.singletonMap("cql", "SELECT * FROM " + MT_SOURCE_TABLE_B)));
        CassandraSourceFactory factory = new CassandraSourceFactory();
        TableSourceFactoryContext context = dryRunContext(options);
        List<CatalogTable> expected =
                factory.createSource(context).createSource().getProducedCatalogTables();
        List<CatalogTable> actual = factory.inferSchemaForDryRun(context);
        Assertions.assertEquals(2, actual.size());
        Map<String, SeaTunnelRowType> expectedTypes = new HashMap<>();
        expected.forEach(
                table ->
                        expectedTypes.put(
                                table.getTableId().toString(), table.getSeaTunnelRowType()));
        actual.forEach(
                table ->
                        Assertions.assertEquals(
                                expectedTypes.get(table.getTableId().toString()),
                                table.getSeaTunnelRowType()));
    }

    @Test
    public void testDryRunMissingKeyspace() {
        Map<String, Object> options = dryRunOptions();
        options.put("keyspace", "missing_dry_run_keyspace");
        options.put("cql", "SELECT * FROM source_table");
        Assertions.assertThrows(
                IllegalStateException.class,
                () -> new CassandraSourceFactory().inferSchemaForDryRun(dryRunContext(options)));
    }

    private TableSourceFactoryContext dryRunContext(Map<String, Object> options) {
        return new TableSourceFactoryContext(
                ReadonlyConfig.fromMap(options), getClass().getClassLoader());
    }

    @Test
    public void testDryRunAuthenticatedConnection() throws Exception {
        try (GenericContainer<?> authenticated =
                new GenericContainer<>(CASSANDRA_DOCKER_IMAGE)
                        .withExposedPorts(PORT)
                        .withCommand(
                                "bash",
                                "-ec",
                                "sed -i 's/^authenticator: .*/authenticator: PasswordAuthenticator/' /etc/cassandra/cassandra.yaml; exec docker-entrypoint.sh cassandra -f")
                        .waitingFor(
                                Wait.forLogMessage(".*Starting listening for CQL clients.*\\n", 1)
                                        .withStartupTimeout(Duration.ofMinutes(3)))) {
            authenticated.start();
            Map<String, Object> options = dryRunOptions();
            options.put("host", authenticated.getHost() + ":" + authenticated.getMappedPort(PORT));
            options.put("username", "cassandra");
            options.put("password", "cassandra");
            options.put("keyspace", "system");
            options.put("cql", "SELECT key FROM local");
            // Cassandra creates its initial superuser asynchronously after accepting connections.
            Awaitility.await()
                    .ignoreException(IllegalStateException.class)
                    .atMost(Duration.ofSeconds(90))
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1,
                                            new CassandraSourceFactory()
                                                    .inferSchemaForDryRun(dryRunContext(options))
                                                    .size()));
            options.put("password", "incorrect-dry-run-password");
            IllegalStateException failure =
                    Assertions.assertThrows(
                            IllegalStateException.class,
                            () ->
                                    new CassandraSourceFactory()
                                            .inferSchemaForDryRun(dryRunContext(options)));
            Assertions.assertNull(failure.getCause());
            Assertions.assertFalse(failure.toString().contains("incorrect-dry-run-password"));
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK})
    public void testDryRunPackagedCli(TestContainer testContainer) throws Exception {
        testContainer.executeExtraCommands(
                engine ->
                        ContainerUtil.copyConnectorJarToContainer(
                                engine,
                                CASSANDRA_JOB_CONFIG,
                                "seatunnel-connectors-v2",
                                "connector-",
                                "seatunnel",
                                AbstractTestContainer.SEATUNNEL_HOME));
        testContainer.copyFileToContainer("/cassandra-dry-run.conf", "/tmp/cassandra-dry-run.conf");
        Container.ExecResult success =
                testContainer.executeBaseCommand(
                        new String[] {
                            "--config",
                            "/tmp/cassandra-dry-run.conf",
                            "--dry-run",
                            "connect",
                            "-i",
                            "dry_run_keyspace=test"
                        });
        Assertions.assertEquals(0, success.getExitCode());
        Assertions.assertTrue(success.getStdout().contains("source[0](Cassandra): VALIDATED"));
        Container.ExecResult failure =
                testContainer.executeBaseCommand(
                        new String[] {
                            "--config",
                            "/tmp/cassandra-dry-run.conf",
                            "--dry-run",
                            "connect",
                            "-i",
                            "dry_run_keyspace=missing_dry_run_keyspace"
                        });
        Assertions.assertNotEquals(0, failure.getExitCode());
        Assertions.assertNull(getRow());
    }

    @Test
    public void testDryRunMissingTable() {
        Map<String, Object> options = dryRunOptions();
        options.put("cql", "SELECT * FROM missing_dry_run_table");
        Assertions.assertThrows(
                IllegalStateException.class,
                () ->
                        new CassandraSourceFactory()
                                .inferSchemaForDryRun(
                                        new TableSourceFactoryContext(
                                                ReadonlyConfig.fromMap(options),
                                                getClass().getClassLoader())));
    }

    private Map<String, Object> dryRunOptions() {
        Map<String, Object> options = new HashMap<>();
        options.put("host", container.getHost() + ":" + container.getMappedPort(PORT));
        options.put("keyspace", KEYSPACE);
        options.put("datacenter", DATACENTER);
        return options;
    }

    @Test
    public void testCollectionCodecsOnCassandraRow() {
        session.execute(
                "CREATE TABLE test.collection_codecs (id int PRIMARY KEY, numbers list<varint>, "
                        + "addresses set<inet>, times map<text, timestamp>, data map<text, blob>)");
        session.execute(
                "INSERT INTO test.collection_codecs (id, numbers, addresses, times, data) "
                        + "VALUES (1, [12345678901234567890], {'192.0.2.1'}, {'t': 1234}, {'b': 0x01ff})");
        Row row =
                session.execute(
                                "SELECT numbers, addresses, times, data FROM test.collection_codecs WHERE id = 1")
                        .one();
        SeaTunnelRow converted = TypeConvertUtil.buildSeaTunnelRow(row);
        Assertions.assertArrayEquals(
                new String[] {"12345678901234567890"}, (String[]) converted.getField(0));
        Assertions.assertArrayEquals(new String[] {"192.0.2.1"}, (String[]) converted.getField(1));
        Assertions.assertEquals(
                Map.of(
                        "t",
                        LocalDateTime.ofInstant(
                                Instant.ofEpochMilli(1234), ZoneId.systemDefault())),
                converted.getField(2));
        Assertions.assertArrayEquals(
                new Byte[] {1, -1}, (Byte[]) ((Map<?, ?>) converted.getField(3)).get("b"));
    }

    @TestTemplate
    public void testCassandra(TestContainer container) throws Exception {
        // The job must clear these values: a NULL cell is written as NULL, not left unset
        session.execute(
                SimpleStatement.builder(
                                String.format(
                                        "insert into %s (id, c_text, c_int, c_list_int)"
                                                + " values (%d, 'old value', 7, [1, 2])",
                                        SINK_TABLE, NULL_CELLS_ROW_ID))
                        .setKeyspace(KEYSPACE)
                        .build());
        Container.ExecResult execResult = container.executeJob(CASSANDRA_JOB_CONFIG);
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertNotNull(getRow());
        assertNullCellsStayNull();
        compareResult();
        clearSinkTable();
        Assertions.assertNull(getRow());
    }

    /**
     * The configured sink field order differs from the input row order, so every value has to be
     * bound through the cached row position. A writer that reused the configured order would bind
     * the id into the int column and the values would not match the named assertions below.
     */
    @TestTemplate
    public void testCassandraBindsFieldsByRowPositionWhenTheOrderDiffers(TestContainer container)
            throws Exception {
        session.execute(
                SimpleStatement.builder(
                                "insert into reorder_source (id, c_text, c_int)"
                                        + " values (1001, 'kept', 42)")
                        .setKeyspace(KEYSPACE)
                        .build());
        try {
            Container.ExecResult execResult = container.executeJob(REORDER_JOB_CONFIG);
            Assertions.assertEquals(0, execResult.getExitCode());
            Row row =
                    session.execute(
                                    SimpleStatement.builder(
                                                    "select c_int, c_text, id from reorder_sink"
                                                            + " where id = 1001")
                                            .setKeyspace(KEYSPACE)
                                            .build())
                            .one();
            Assertions.assertNotNull(row, "the sink row must exist");
            Assertions.assertEquals(42, row.getInt("c_int"));
            Assertions.assertEquals("kept", row.getString("c_text"));
            Assertions.assertEquals(1001L, row.getLong("id"));
        } finally {
            session.execute(
                    SimpleStatement.builder("delete from reorder_source where id = 1001")
                            .setKeyspace(KEYSPACE)
                            .build());
            session.execute(
                    SimpleStatement.builder("delete from reorder_sink where id = 1001")
                            .setKeyspace(KEYSPACE)
                            .build());
        }
    }

    @TestTemplate
    public void testNullPrimaryKeyFailsTheJob(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob(NULL_PRIMARY_KEY_JOB_CONFIG);
        Assertions.assertNotEquals(0, execResult.getExitCode());
        Assertions.assertTrue(
                (execResult.getStdout() + execResult.getStderr())
                        .contains("Primary key column id of table sink_table is NULL"));
        Assertions.assertNull(getRow());
    }

    /**
     * The server rejects the only row, which is larger than its mutation limit. The job has to fail
     * with either write mode and the default restarts: an asynchronous write used to be only
     * logged, and a synchronous batch used to be sent only after the final checkpoint, so the
     * restored job finished without the row (#13286).
     */
    @TestTemplate
    public void testRejectedRowFailsTheJob(TestContainer container) throws Exception {
        Map<Boolean, String> expectedErrors = new HashMap<>();
        expectedErrors.put(true, "1 of 1 writes to table sink_table failed");
        expectedErrors.put(false, "Cannot write a row to table sink_table");
        for (Map.Entry<Boolean, String> expected : expectedErrors.entrySet()) {
            Container.ExecResult execResult =
                    container.executeJob(
                            OVERSIZED_ROW_JOB_CONFIG,
                            Collections.singletonList("async_write=" + expected.getKey()));
            String output = execResult.getStdout() + execResult.getStderr();
            Assertions.assertNotEquals(
                    0, execResult.getExitCode(), "async_write = " + expected.getKey());
            Assertions.assertTrue(
                    output.contains(expected.getValue()), "async_write = " + expected.getKey());
            Assertions.assertNull(getRow());
        }
    }

    @TestTemplate
    public void testCassandraMultiTableSource(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob(CASSANDRA_MULTI_TABLE_JOB_CONFIG);
        Assertions.assertEquals(0, execResult.getExitCode());
        long sinkCount = getMTSinkRowCount();
        Assertions.assertEquals(MT_ROWS_PER_TABLE * 2L, sinkCount);
        Set<Long> sinkIds = getMTSinkIds();
        for (long i = 0; i < MT_ROWS_PER_TABLE; i++) {
            Assertions.assertTrue(
                    sinkIds.contains(i), "Expected id " + i + " from mt_source_a in sink");
        }
        for (long i = MT_ROWS_PER_TABLE; i < MT_ROWS_PER_TABLE * 2L; i++) {
            Assertions.assertTrue(
                    sinkIds.contains(i), "Expected id " + i + " from mt_source_b in sink");
        }
        clearMTSinkTable();
    }

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        this.container =
                new CassandraContainer<>(CASSANDRA_DOCKER_IMAGE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(HOST)
                        .withLogConsumer(
                                new Slf4jLogConsumer(
                                        DockerLoggerFactory.getLogger(CASSANDRA_DOCKER_IMAGE)));
        Startables.deepStart(Stream.of(this.container)).join();
        log.info("Cassandra container started");
        Awaitility.given()
                .ignoreExceptions()
                .await()
                .atMost(180L, TimeUnit.SECONDS)
                .untilAsserted(this::initConnection);
        this.initializeCassandraTable();
        this.batchInsertData();
        this.initializeMTTables();
        this.batchInsertMTData();
        this.initializeReorderTables();
    }

    private void initializeCassandraTable() {
        initCassandraConfig();
        createKeyspace();
        try {
            session.execute(
                    SimpleStatement.builder(config.getString(SOURCE_TABLE))
                            .setKeyspace(KEYSPACE)
                            .setTimeout(Duration.ofSeconds(10))
                            .build());
            session.execute(
                    SimpleStatement.builder(config.getString(SINK_TABLE))
                            .setKeyspace(KEYSPACE)
                            .setTimeout(Duration.ofSeconds(10))
                            .build());
        } catch (Exception e) {
            throw new RuntimeException("Initializing Cassandra table failed!", e);
        }
    }

    private void initConnection() {
        try {
            File file = new File(CASSANDRA_DRIVER_CONFIG);
            this.session =
                    CqlSession.builder()
                            .addContactPoint(
                                    new InetSocketAddress(
                                            container.getHost(), container.getMappedPort(PORT)))
                            .withLocalDatacenter(DATACENTER)
                            .withConfigLoader(DriverConfigLoader.fromFile(file))
                            .build();
        } catch (Exception e) {
            throw new RuntimeException("Init connection failed!", e);
        }
    }

    private void batchInsertData() {
        try {
            BatchStatement batchStatement = BatchStatement.builder(BatchType.UNLOGGED).build();
            BoundStatement boundStatement =
                    session.prepare(
                                    SimpleStatement.builder(config.getString(INSERT_CQL))
                                            .setKeyspace(KEYSPACE)
                                            .build())
                            .bind();
            for (SeaTunnelRow row : TEST_DATASET.getValue()) {
                BigDecimal decimal = (BigDecimal) row.getField(5);
                UUID uuid = (UUID) row.getField(10);
                boundStatement =
                        boundStatement
                                .setLong(0, (Long) row.getField(0))
                                .setString(1, (String) row.getField(1))
                                .setLong(2, (Long) row.getField(2))
                                .setByteBuffer(3, (ByteBuffer) row.getField(3))
                                .setBoolean(4, (Boolean) row.getField(4))
                                .setBigDecimal(5, decimal)
                                .setDouble(6, (Double) row.getField(6))
                                .setFloat(7, (Float) row.getField(7))
                                .setInt(8, (Integer) row.getField(8))
                                .setInstant(9, (Instant) row.getField(9))
                                .setUuid(10, uuid)
                                .setString(11, (String) row.getField(11))
                                .setBigInteger(12, (BigInteger) row.getField(12))
                                .setUuid(13, (UUID) row.getField(13))
                                .setInetAddress(14, (InetAddress) row.getField(14))
                                .setLocalDate(15, (LocalDate) row.getField(15))
                                .setShort(16, (Short) row.getField(16))
                                .setByte(17, (Byte) row.getField(17))
                                .setList(18, (List<Float>) row.getField(18), Float.class)
                                .setList(19, (List<Integer>) row.getField(19), Integer.class)
                                .setSet(20, (Set<Double>) row.getField(20), Double.class)
                                .setSet(21, (Set<Long>) row.getField(21), Long.class)
                                .setMap(
                                        22,
                                        (Map<String, Integer>) row.getField(22),
                                        String.class,
                                        Integer.class)
                                .setList(23, Collections.singletonList(uuid), UUID.class)
                                .setSet(24, Collections.singleton(uuid), UUID.class)
                                .setMap(
                                        25,
                                        Collections.singletonMap("uid", uuid),
                                        String.class,
                                        UUID.class)
                                .setList(26, Collections.singletonList(decimal), BigDecimal.class);
                batchStatement = batchStatement.add(boundStatement);
            }
            session.execute(batchStatement);
            batchStatement.clear();
            // Every column of this row except the key is NULL.
            session.execute(
                    SimpleStatement.builder(
                                    String.format(
                                            "insert into %s (id) values (%d)",
                                            SOURCE_TABLE, NULL_CELLS_ROW_ID))
                            .setKeyspace(KEYSPACE)
                            .build());
        } catch (Exception e) {
            throw new RuntimeException("Batch insert data failed!", e);
        }
    }

    private void assertNullCellsStayNull() {
        Row row =
                session.execute(
                                SimpleStatement.builder(
                                                String.format(
                                                        "select * from %s where id = %d",
                                                        SINK_TABLE, NULL_CELLS_ROW_ID))
                                        .setKeyspace(KEYSPACE)
                                        .build())
                        .one();
        Assertions.assertNotNull(row, "The sink table has no row with id " + NULL_CELLS_ROW_ID);
        for (ColumnDefinition definition : row.getColumnDefinitions()) {
            String column = definition.getName().asInternal();
            if (!"id".equals(column)) {
                Assertions.assertTrue(row.isNull(column), column);
            }
        }
    }

    private void compareResult() throws IOException {
        String sourceCql = "select * from " + SOURCE_TABLE;
        String sinkCql = "select * from " + SINK_TABLE;

        List<String> columnList =
                Arrays.stream(generateTestDataSet().getKey().getFieldNames())
                        .collect(Collectors.toList());
        ResultSet sourceResultSet =
                session.execute(SimpleStatement.builder(sourceCql).setKeyspace(KEYSPACE).build());
        ResultSet sinkResultSet =
                session.execute(SimpleStatement.builder(sinkCql).setKeyspace(KEYSPACE).build());
        Assertions.assertEquals(
                sourceResultSet.getColumnDefinitions().size(),
                sinkResultSet.getColumnDefinitions().size());
        Iterator<Row> sourceIterator = sourceResultSet.iterator();
        Iterator<Row> sinkIterator = sinkResultSet.iterator();
        while (sourceIterator.hasNext()) {
            Row sourceNext = sourceIterator.next();
            Assertions.assertTrue(
                    sinkIterator.hasNext(),
                    "The sink table has no row for source row id " + sourceNext.getLong("id"));
            Row sinkNext = sinkIterator.next();
            if (sourceNext.getLong("id") != NULL_CELLS_ROW_ID) {
                // The sink columns store the mapped values of the source collections.
                String uuid = sourceNext.getUuid("c_uuid").toString();
                Assertions.assertEquals(
                        Collections.singletonList(uuid),
                        sinkNext.getList("c_list_uuid", String.class));
                Assertions.assertEquals(
                        Collections.singleton(uuid), sinkNext.getSet("c_set_uuid", String.class));
                Assertions.assertEquals(
                        Collections.singletonMap("uid", uuid),
                        sinkNext.getMap("c_map_uuid", String.class, String.class));
                Assertions.assertEquals(
                        Collections.singletonList(
                                sourceNext.getBigDecimal("c_decimal").doubleValue()),
                        sinkNext.getList("c_list_decimal", Double.class));
            }
            for (String column : columnList) {
                Object source = sourceNext.getObject(column);
                Object sink = sinkNext.getObject(column);
                if (!Objects.deepEquals(source, sink)) {
                    InputStream sourceAsciiStream =
                            sourceNext.get(column, ByteArrayInputStream.class);
                    InputStream sinkAsciiStream = sinkNext.get(column, ByteArrayInputStream.class);
                    Assertions.assertNotNull(sourceAsciiStream);
                    Assertions.assertNotNull(sinkAsciiStream);
                    String sourceValue =
                            IOUtils.toString(sourceAsciiStream, StandardCharsets.UTF_8);
                    String sinkValue = IOUtils.toString(sinkAsciiStream, StandardCharsets.UTF_8);
                    Assertions.assertEquals(sourceValue, sinkValue);
                }
            }
        }
        Assertions.assertFalse(
                sinkIterator.hasNext(), "The sink table has more rows than the source table");
    }

    private void createKeyspace() {
        try {
            this.session.execute(
                    "CREATE KEYSPACE IF NOT EXISTS "
                            + KEYSPACE
                            + " WITH replication = \n"
                            + "{'class':'SimpleStrategy','replication_factor':'1'};");
        } catch (Exception e) {
            throw new RuntimeException("Create keyspace failed!", e);
        }
    }

    private void clearSinkTable() {
        try {
            session.execute(
                    SimpleStatement.builder(String.format("truncate table %s", SINK_TABLE))
                            .setKeyspace(KEYSPACE)
                            .build());
        } catch (Exception e) {
            throw new RuntimeException("Test Cassandra server image failed!", e);
        }
    }

    private static Pair<SeaTunnelRowType, List<SeaTunnelRow>> generateTestDataSet() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {
                            "id",
                            "c_ascii",
                            "c_bigint",
                            "c_blob",
                            "c_boolean",
                            "c_decimal",
                            "c_double",
                            "c_float",
                            "c_int",
                            "c_timestamp",
                            "c_uuid",
                            "c_text",
                            "c_varint",
                            "c_timeuuid",
                            "c_inet",
                            "c_date",
                            "c_smallint",
                            "c_tinyint",
                            "c_list_float",
                            "c_list_int",
                            "c_set_double",
                            "c_set_bigint",
                            "c_map"
                        },
                        new SeaTunnelDataType[] {
                            BasicType.LONG_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.LONG_TYPE,
                            ArrayType.BYTE_ARRAY_TYPE,
                            BasicType.BOOLEAN_TYPE,
                            new DecimalType(9, 4),
                            BasicType.DOUBLE_TYPE,
                            BasicType.FLOAT_TYPE,
                            BasicType.INT_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            LocalTimeType.LOCAL_DATE_TYPE,
                            BasicType.SHORT_TYPE,
                            BasicType.BYTE_TYPE,
                            ArrayType.FLOAT_ARRAY_TYPE,
                            ArrayType.INT_ARRAY_TYPE,
                            ArrayType.DOUBLE_ARRAY_TYPE,
                            ArrayType.LONG_ARRAY_TYPE,
                            new MapType<>(BasicType.STRING_TYPE, BasicType.INT_TYPE)
                        });
        List<SeaTunnelRow> rows = new ArrayList<>();
        for (int i = 0; i < 50; ++i) {
            SeaTunnelRow row;
            try {
                row =
                        new SeaTunnelRow(
                                new Object[] {
                                    (long) i,
                                    String.valueOf(i),
                                    (long) i,
                                    ByteBuffer.wrap(new byte[] {Byte.parseByte("1")}),
                                    Boolean.FALSE,
                                    BigDecimal.valueOf(11L, 2),
                                    Double.parseDouble("1.1"),
                                    Float.parseFloat("2.1"),
                                    i,
                                    Instant.now(),
                                    UUID.randomUUID(),
                                    "text",
                                    new BigInteger("12345678909876543210"),
                                    Uuids.timeBased(),
                                    InetAddress.getByName("1.2.3.4"),
                                    LocalDate.now(),
                                    Short.parseShort("1"),
                                    Byte.parseByte("1"),
                                    Collections.singletonList((float) i),
                                    Collections.singletonList(i),
                                    Collections.singleton(Double.valueOf("1.1")),
                                    Collections.singleton((long) i),
                                    Collections.singletonMap("key_" + i, i)
                                });
            } catch (UnknownHostException e) {
                throw new RuntimeException("Generate Test DataSet Failed!", e);
            }
            rows.add(row);
        }
        return Pair.of(rowType, rows);
    }

    private Row getRow() {
        try {
            String sql = String.format("select * from %s limit 1", SINK_TABLE);
            ResultSet resultSet =
                    session.execute(SimpleStatement.builder(sql).setKeyspace(KEYSPACE).build());
            return resultSet.one();
        } catch (Exception e) {
            throw new RuntimeException("test cassandra server image failed!", e);
        }
    }

    private void initializeReorderTables() {
        try {
            session.execute(
                    SimpleStatement.builder(config.getString("reorder_source"))
                            .setKeyspace(KEYSPACE)
                            .setTimeout(Duration.ofSeconds(10))
                            .build());
            session.execute(
                    SimpleStatement.builder(config.getString("reorder_sink"))
                            .setKeyspace(KEYSPACE)
                            .setTimeout(Duration.ofSeconds(10))
                            .build());
        } catch (Exception e) {
            throw new RuntimeException("Initializing the reordered-field tables failed!", e);
        }
    }

    private void initializeMTTables() {
        try {
            session.execute(
                    SimpleStatement.builder(config.getString(MT_SOURCE_TABLE_A))
                            .setKeyspace(KEYSPACE)
                            .setTimeout(Duration.ofSeconds(10))
                            .build());
            session.execute(
                    SimpleStatement.builder(config.getString(MT_SOURCE_TABLE_B))
                            .setKeyspace(KEYSPACE)
                            .setTimeout(Duration.ofSeconds(10))
                            .build());
            session.execute(
                    SimpleStatement.builder(config.getString(MT_SINK_TABLE))
                            .setKeyspace(KEYSPACE)
                            .setTimeout(Duration.ofSeconds(10))
                            .build());
        } catch (Exception e) {
            throw new RuntimeException("Initializing MT tables failed!", e);
        }
    }

    private void batchInsertMTData() {
        try {
            BoundStatement stmtA =
                    session.prepare(
                                    SimpleStatement.builder(config.getString(MT_INSERT_A))
                                            .setKeyspace(KEYSPACE)
                                            .build())
                            .bind();
            BatchStatement batchA = BatchStatement.builder(BatchType.UNLOGGED).build();
            for (int i = 0; i < MT_ROWS_PER_TABLE; i++) {
                batchA = batchA.add(stmtA.setLong(0, i).setInt(1, i));
            }
            session.execute(batchA);

            BoundStatement stmtB =
                    session.prepare(
                                    SimpleStatement.builder(config.getString(MT_INSERT_B))
                                            .setKeyspace(KEYSPACE)
                                            .build())
                            .bind();
            BatchStatement batchB = BatchStatement.builder(BatchType.UNLOGGED).build();
            for (int i = MT_ROWS_PER_TABLE; i < MT_ROWS_PER_TABLE * 2; i++) {
                batchB = batchB.add(stmtB.setLong(0, i).setInt(1, i));
            }
            session.execute(batchB);
        } catch (Exception e) {
            throw new RuntimeException("Batch insert MT data failed!", e);
        }
    }

    private long getMTSinkRowCount() {
        ResultSet rs =
                session.execute(
                        SimpleStatement.builder("select count(*) from " + MT_SINK_TABLE)
                                .setKeyspace(KEYSPACE)
                                .build());
        Row row = rs.one();
        return row != null ? row.getLong(0) : 0;
    }

    private Set<Long> getMTSinkIds() {
        ResultSet rs =
                session.execute(
                        SimpleStatement.builder("select id from " + MT_SINK_TABLE)
                                .setKeyspace(KEYSPACE)
                                .build());
        return rs.all().stream().map(row -> row.getLong(0)).collect(Collectors.toSet());
    }

    private void clearMTSinkTable() {
        session.execute(
                SimpleStatement.builder(String.format("truncate table %s", MT_SINK_TABLE))
                        .setKeyspace(KEYSPACE)
                        .build());
    }

    private void initCassandraConfig() {
        File file = ContainerUtil.getResourcesFile(INIT_CASSANDRA_PATH);
        Config config = ConfigFactory.parseFile(file);
        assert config.hasPath(SOURCE_TABLE)
                && config.hasPath(SINK_TABLE)
                && config.hasPath(INSERT_CQL)
                && config.hasPath(MT_SOURCE_TABLE_A)
                && config.hasPath(MT_SOURCE_TABLE_B)
                && config.hasPath(MT_SINK_TABLE)
                && config.hasPath(MT_INSERT_A)
                && config.hasPath(MT_INSERT_B)
                && config.hasPath("reorder_source")
                && config.hasPath("reorder_sink");
        this.config = config;
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {
        if (this.session != null) {
            this.session.close();
        }
        if (this.container != null) {
            this.container.close();
        }
    }
}
