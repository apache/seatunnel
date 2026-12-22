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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.HybridPendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.IncrementalPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.PendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotSplitsReportEvent;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.MySqlIncrementalSourceFactory;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlContainer;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlVersion;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.UniqueDatabase;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import io.debezium.relational.TableId;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK},
        disabledReason = "Currently SPARK and FLINK do not support restore")
public class MysqlCDCCheckpointRestoreIT extends TestSuiteBase implements TestResource {

    private static final String MYSQL_HOST = "mysql_cdc_e2e";
    private static final String MYSQL_USER_NAME = "mysqluser";
    private static final String MYSQL_USER_PASSWORD = "mysqlpw";
    private static final String MYSQL_DATABASE = "mysql_cdc";
    private static final String SOURCE_TABLE = "mysql_cdc_e2e_source_table_no_primary_key";
    private static final String SINK_TABLE = "mysql_cdc_e2e_sink_table_checkpoint_restore";
    private static final String CONF_FILE = "/mysqlcdc_to_mysql_with_checkpoint_restore.conf";

    private static final String SOURCE_SQL_TEMPLATE =
            "select id, cast(f_binary as char) as f_binary, cast(f_blob as char) as f_blob, cast(f_long_varbinary as char) as f_long_varbinary,"
                    + " cast(f_longblob as char) as f_longblob, cast(f_tinyblob as char) as f_tinyblob, cast(f_varbinary as char) as f_varbinary,"
                    + " f_smallint, f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer, f_integer_unsigned,"
                    + " f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double, f_double_precision, f_longtext, f_mediumtext,"
                    + " f_text, f_tinytext, f_varchar, f_date, f_datetime, f_timestamp, f_bit1, cast(f_bit64 as char) as f_bit64, f_char,"
                    + " f_enum, cast(f_mediumblob as char) as f_mediumblob, f_long_varchar, f_real, f_time, f_tinyint, f_tinyint_unsigned,"
                    + " f_json, f_year from %s.%s";
    private static final String SINK_SQL_TEMPLATE =
            "select id, cast(f_binary as char) as f_binary, cast(f_blob as char) as f_blob, cast(f_long_varbinary as char) as f_long_varbinary,"
                    + " cast(f_longblob as char) as f_longblob, cast(f_tinyblob as char) as f_tinyblob, cast(f_varbinary as char) as f_varbinary,"
                    + " f_smallint, f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer, f_integer_unsigned,"
                    + " f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double, f_double_precision, f_longtext, f_mediumtext,"
                    + " f_text, f_tinytext, f_varchar, f_date, f_datetime, f_timestamp, f_bit1, cast(f_bit64 as char) as f_bit64, f_char,"
                    + " f_enum, cast(f_mediumblob as char) as f_mediumblob, f_long_varchar, f_real, f_time, f_tinyint, f_tinyint_unsigned,"
                    + " f_json, cast(f_year as year) from %s.%s";

    private static final MySqlContainer MYSQL_CONTAINER = createMySqlContainer(MySqlVersion.V8_0);

    private final UniqueDatabase inventoryDatabase =
            new UniqueDatabase(
                    MYSQL_CONTAINER,
                    MYSQL_DATABASE,
                    MYSQL_USER_NAME,
                    MYSQL_USER_PASSWORD,
                    MYSQL_DATABASE);

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.ofClassName("com.mysql.cj.jdbc.Driver")
                            .copyTo(container, "/tmp/seatunnel/plugins/MySQL-CDC/lib");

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

    @BeforeAll
    @Override
    public void startUp() {
        log.info("The second stage: Starting Mysql containers...");
        Startables.deepStart(Stream.of(MYSQL_CONTAINER)).join();
        log.info("Mysql Containers are started");
        inventoryDatabase.createAndInitialize();
        log.info("Mysql ddl execution is complete");
    }

    @TestTemplate
    public void testMysqlCdcRestoreFromCheckpointWithoutSnapshotReplay(TestContainer container)
            throws Exception {
        clearTable(MYSQL_DATABASE, SOURCE_TABLE);
        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 1, 2, 3);
        createAppendOnlySinkTable(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        long sourceJobId = JobIdGenerator.newJobId();
        long restoreJobId = JobIdGenerator.newJobId();
        CompletableFuture<Container.ExecResult> sourceJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(CONF_FILE, String.valueOf(sourceJobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        container.getCompletedCheckpointCount(
                                                        String.valueOf(sourceJobId))
                                                > 0));

        container.stopJob(String.valueOf(sourceJobId));
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "CANCELED",
                                        container.getJobStatus(String.valueOf(sourceJobId))));
        Assertions.assertEquals(0, sourceJobFuture.get().getExitCode());

        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 11, 12);

        CompletableFuture<Container.ExecResult> restoreFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJobWithCheckpoint(
                                        CONF_FILE,
                                        String.valueOf(sourceJobId),
                                        String.valueOf(restoreJobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 21, 22);
        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 1));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 2));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 3));
        container.stopJob(String.valueOf(restoreJobId));
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "CANCELED",
                                        container.getJobStatus(String.valueOf(restoreJobId))));
        Assertions.assertEquals(0, restoreFuture.get().getExitCode());
    }

    /**
     * Verifies that a savepoint taken after the incremental stream starts can restore the same job
     * without replaying already replicated CDC records.
     *
     * @param container engine test container used to run and restore the job
     * @throws Exception when savepoint or restore fails
     */
    @TestTemplate
    public void testMysqlCdcSavepointRestoreDuringIncrementalStreaming(TestContainer container)
            throws Exception {
        clearTable(MYSQL_DATABASE, SOURCE_TABLE);
        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 1, 2, 3);
        createAppendOnlySinkTable(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        long jobId = JobIdGenerator.newJobId();
        CompletableFuture<Container.ExecResult> sourceJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(CONF_FILE, String.valueOf(jobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);
        awaitCompletedCheckpointCountAtLeast(container, jobId, 1);

        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 11, 12);
        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        Assertions.assertEquals(0, container.savepointJob(String.valueOf(jobId)).getExitCode());
        awaitJobStatus(container, jobId, "SAVEPOINT_DONE");
        Assertions.assertEquals(0, sourceJobFuture.get().getExitCode());

        CompletableFuture<Container.ExecResult> restoreFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJob(CONF_FILE, String.valueOf(jobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitJobStatus(container, jobId, "RUNNING");
        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 21, 22);
        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 1));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 2));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 3));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 11));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 12));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 21));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 22));

        container.stopJob(String.valueOf(jobId));
        awaitJobStatus(container, jobId, "CANCELED");
        Assertions.assertEquals(0, restoreFuture.get().getExitCode());
    }

    /**
     * Verifies that a full pipeline failure after completed checkpoints can restore from the last
     * checkpoint and converge source and sink contents again.
     *
     * @param container engine test container used to run and restore the job
     * @throws Exception when the failure injection or restore flow fails
     */
    @TestTemplate
    public void testMysqlCdcRestoresAfterCheckpointedFullPipelineFailure(TestContainer container)
            throws Exception {
        clearTable(MYSQL_DATABASE, SOURCE_TABLE);
        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 1, 2, 3);
        createAppendOnlySinkTable(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        long sourceJobId = JobIdGenerator.newJobId();
        long restoreJobId = JobIdGenerator.newJobId();
        CompletableFuture<Container.ExecResult> sourceJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(CONF_FILE, String.valueOf(sourceJobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);
        awaitCompletedCheckpointCountAtLeast(container, sourceJobId, 1);

        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 11, 12);
        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);
        awaitCompletedCheckpointCountAtLeast(container, sourceJobId, 2);

        addPrimaryKeyOnId(MYSQL_DATABASE, SINK_TABLE);

        // Insert a duplicate id after the checkpoint to trigger a sink-side pipeline failure
        // without deleting already replicated sink data.
        insertCheckpointRestoreRow(MYSQL_DATABASE, SOURCE_TABLE, 12);
        awaitJobStatus(container, sourceJobId, "FAILED");
        Assertions.assertNotEquals(0, sourceJobFuture.get().getExitCode());

        dropPrimaryKey(MYSQL_DATABASE, SINK_TABLE);
        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 21, 22);

        CompletableFuture<Container.ExecResult> restoreFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJobWithCheckpoint(
                                        CONF_FILE,
                                        String.valueOf(sourceJobId),
                                        String.valueOf(restoreJobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitJobStatus(container, restoreJobId, "RUNNING");
        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 1));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 2));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 3));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 11));
        Assertions.assertEquals(2L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 12));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 21));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 22));

        container.stopJob(String.valueOf(restoreJobId));
        awaitJobStatus(container, restoreJobId, "CANCELED");
        Assertions.assertEquals(0, restoreFuture.get().getExitCode());
    }

    /**
     * Exercises binlog output for reader ownership recovery under both legacy and current
     * checkpoints.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    void testIncrementalReaderOwnershipRecovery(boolean legacy) throws Exception {
        List<String> tableNames = Arrays.asList("restore_owner_a", "restore_owner_b");
        BinlogOffset start;
        BinlogOffset end;
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            for (String table : tableNames) {
                statement.execute("DROP TABLE IF EXISTS " + MYSQL_DATABASE + "." + table);
                statement.execute(
                        "CREATE TABLE " + MYSQL_DATABASE + "." + table + " (id INT PRIMARY KEY)");
                statement.execute("INSERT INTO " + MYSQL_DATABASE + "." + table + " VALUES (1)");
            }
            try (ResultSet status = statement.executeQuery("SHOW MASTER STATUS")) {
                Assertions.assertTrue(status.next());
                start = new BinlogOffset(status.getString("File"), status.getLong("Position"));
            }
            for (String table : tableNames) {
                statement.execute("INSERT INTO " + MYSQL_DATABASE + "." + table + " VALUES (2)");
            }
            try (ResultSet status = statement.executeQuery("SHOW MASTER STATUS")) {
                Assertions.assertTrue(status.next());
                end = new BinlogOffset(status.getString("File"), status.getLong("Position"));
            }
        }
        List<String> capturedTables =
                tableNames.stream()
                        .map(table -> MYSQL_DATABASE + "." + table)
                        .collect(Collectors.toList());
        MySqlIncrementalSourceFactory sourceFactory = new MySqlIncrementalSourceFactory();
        Map<String, Object> options = new HashMap<>();
        options.put(ConnectorCommonOptions.PLUGIN_NAME.key(), sourceFactory.factoryIdentifier());
        options.put("url", MYSQL_CONTAINER.getJdbcUrl());
        options.put("username", MYSQL_USER_NAME);
        options.put("password", MYSQL_USER_PASSWORD);
        options.put("table-names", capturedTables);
        options.put("server-id", "6654-6655");
        options.put("startup.mode", "specific");
        options.put("startup.specific-offset.file", start.getFilename());
        options.put("startup.specific-offset.pos", start.getPosition());
        options.put("stop.mode", "specific");
        options.put("stop.specific-offset.file", end.getFilename());
        options.put("stop.specific-offset.pos", end.getPosition());
        options.put("incremental.parallelism", 1);
        SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> source =
                sourceFactory
                        .<SeaTunnelRow, SourceSplitBase, PendingSplitsState>restoreSource(
                                new TableSourceFactoryContext(
                                        ReadonlyConfig.fromMap(options),
                                        getClass().getClassLoader()),
                                Collections.emptyList())
                        .createSource();
        SourceSplitEnumerator.Context<SourceSplitBase> enumContext =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(enumContext.currentParallelism()).thenReturn(2);
        Mockito.when(enumContext.registeredReaders())
                .thenReturn(new HashSet<>(Arrays.asList(0, 1)));
        IncrementalPhaseState checkpoint =
                legacy
                        ? new IncrementalPhaseState(start, end, true)
                        : new IncrementalPhaseState(
                                start,
                                end,
                                true,
                                Collections.emptyList(),
                                capturedTables.stream()
                                        .map(TableId::parse)
                                        .collect(Collectors.toSet()));
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enumerator =
                source.restoreEnumerator(enumContext, checkpoint);
        List<SourceReader<SeaTunnelRow, SourceSplitBase>> readers = new ArrayList<>();
        Set<Integer> finished = new HashSet<>();
        List<String> records = new ArrayList<>();
        Collector<SeaTunnelRow> collector = Mockito.mock(Collector.class);
        Mockito.when(collector.getCheckpointLock()).thenReturn(records);
        Mockito.doAnswer(
                        invocation -> {
                            SeaTunnelRow row = invocation.getArgument(0);
                            records.add(row.getTableId() + ":" + row.getField(0));
                            return null;
                        })
                .when(collector)
                .collect(Mockito.any(SeaTunnelRow.class));
        try {
            for (int i = 0; i < 2; i++) {
                int readerId = i;
                SourceReader.Context readerContext =
                        Mockito.mock(SourceReader.Context.class, Mockito.RETURNS_DEEP_STUBS);
                Mockito.when(readerContext.getIndexOfSubtask()).thenReturn(readerId);
                Mockito.when(readerContext.getBoundedness()).thenReturn(source.getBoundedness());
                Mockito.doAnswer(
                                invocation -> {
                                    enumerator.handleSplitRequest(readerId);
                                    return null;
                                })
                        .when(readerContext)
                        .sendSplitRequest();
                Mockito.doAnswer(
                                invocation -> {
                                    enumerator.handleSourceEvent(
                                            readerId, invocation.getArgument(0));
                                    return null;
                                })
                        .when(readerContext)
                        .sendSourceEventToEnumerator(Mockito.any(SourceEvent.class));
                Mockito.doAnswer(
                                invocation -> {
                                    finished.add(readerId);
                                    return null;
                                })
                        .when(readerContext)
                        .signalNoMoreElement();
                SourceReader<SeaTunnelRow, SourceSplitBase> reader =
                        source.createReader(readerContext);
                readers.add(reader);
                reader.open();
            }
            IncrementalSplit split =
                    new IncrementalSplit(
                            "incremental-split-0",
                            capturedTables.stream()
                                    .map(TableId::parse)
                                    .collect(Collectors.toList()),
                            start,
                            end,
                            Collections.emptyList());
            readers.get(1).addSplits(Collections.singletonList(split));
            Mockito.doAnswer(
                            invocation -> {
                                readers.get((Integer) invocation.getArgument(0))
                                        .addSplits(
                                                Collections.singletonList(
                                                        invocation.getArgument(1)));
                                return null;
                            })
                    .when(enumContext)
                    .assignSplit(Mockito.anyInt(), Mockito.any(SourceSplitBase.class));
            Mockito.doAnswer(
                            invocation -> {
                                readers.get((Integer) invocation.getArgument(0))
                                        .handleSourceEvent(invocation.getArgument(1));
                                return null;
                            })
                    .when(enumContext)
                    .sendEventToSourceReader(Mockito.anyInt(), Mockito.any(SourceEvent.class));
            Mockito.doAnswer(
                            invocation -> {
                                readers.get((Integer) invocation.getArgument(0))
                                        .handleNoMoreSplits();
                                return null;
                            })
                    .when(enumContext)
                    .signalNoMoreSplits(Mockito.anyInt());
            enumerator.open();
            enumerator.run();
            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(
                            () -> {
                                for (int i = 0; i < readers.size(); i++) {
                                    if (!finished.contains(i)) {
                                        readers.get(i).pollNext(collector);
                                    }
                                }
                                Assertions.assertEquals(2, finished.size());
                            });
            Assertions.assertEquals(
                    capturedTables.stream()
                            .map(table -> table + ":2")
                            .sorted()
                            .collect(Collectors.toList()),
                    records.stream().sorted().collect(Collectors.toList()));
        } finally {
            for (SourceReader<SeaTunnelRow, SourceSplitBase> reader : readers) {
                reader.close();
            }
            enumerator.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void testConsecutiveRestoresWithAddedTablePreserveIncrementalChanges() throws Exception {
        String fullTableA = MYSQL_DATABASE + ".restore_consec_a";
        String fullTableB = MYSQL_DATABASE + ".restore_consec_b";
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + fullTableA);
            statement.execute("DROP TABLE IF EXISTS " + fullTableB);
            statement.execute("CREATE TABLE " + fullTableA + " (id INT PRIMARY KEY)");
            statement.execute("CREATE TABLE " + fullTableB + " (id INT PRIMARY KEY)");
            statement.execute("INSERT INTO " + fullTableA + " VALUES (1), (2), (3)");
        }

        List<String> emittedRecords = Collections.synchronizedList(new ArrayList<>());
        Collector<SeaTunnelRow> collector = Mockito.mock(Collector.class);
        Mockito.when(collector.getCheckpointLock()).thenReturn(emittedRecords);
        Mockito.doAnswer(
                        invocation -> {
                            SeaTunnelRow row = invocation.getArgument(0);
                            emittedRecords.add(row.getTableId() + ":" + row.getField(0));
                            return null;
                        })
                .when(collector)
                .collect(Mockito.any(SeaTunnelRow.class));

        SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> sourcePhase1 =
                createInitialMySqlCdcSource(Collections.singletonList(fullTableA), "6656-6656");
        Serializer<PendingSplitsState> enumSerializer = sourcePhase1.getEnumeratorStateSerializer();
        Serializer<SourceSplitBase> splitSerializer = sourcePhase1.getSplitSerializer();
        byte[] checkpoint1EnumBytes;
        List<byte[]> checkpoint1SplitBytes;
        SourceSplitEnumerator.Context<SourceSplitBase> enumCtx1 =
                createSingleReaderEnumeratorContext();
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum1 =
                sourcePhase1.createEnumerator(enumCtx1);
        SourceReader<SeaTunnelRow, SourceSplitBase> reader1 =
                createWiredSingleReader(sourcePhase1, enum1, enumCtx1, null);
        try {
            reader1.open();
            enum1.open();
            enum1.run();
            awaitExpectedRecords(
                    reader1,
                    collector,
                    emittedRecords,
                    Arrays.asList(fullTableA + ":1", fullTableA + ":2", fullTableA + ":3"));
            executeSql("INSERT INTO " + fullTableA + " VALUES (101)");
            awaitExpectedRecords(
                    reader1,
                    collector,
                    emittedRecords,
                    Collections.singletonList(fullTableA + ":101"));

            PendingSplitsState state1 = enum1.snapshotState(1L);
            List<SourceSplitBase> readerSplits1 = reader1.snapshotState(1L);
            Assertions.assertEquals(1, readerSplits1.size());
            Assertions.assertTrue(readerSplits1.get(0).isIncrementalSplit());
            checkpoint1EnumBytes = enumSerializer.serialize(state1);
            checkpoint1SplitBytes = serializeSplits(splitSerializer, readerSplits1);
        } finally {
            reader1.close();
            enum1.close();
        }

        // Write offline changes while stopped after C1: A:102 lies between C1 and B's snapshot.
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("INSERT INTO " + fullTableA + " VALUES (102)");
            statement.execute("INSERT INTO " + fullTableB + " VALUES (1), (2), (3), (4)");
            statement.execute("ANALYZE TABLE " + fullTableB);
        }

        // Restore 1: add table B; take checkpoint C2 after B's first snapshot split reports while
        // another snapshot split is still pending, so C2 queues A in remainingSplits.
        List<String> bothTables = Arrays.asList(fullTableA, fullTableB);
        SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> sourcePhase2 =
                createInitialMySqlCdcSource(bothTables, "6657-6657");
        byte[] checkpoint2EnumBytes;
        List<byte[]> checkpoint2SplitBytes;
        SourceSplitEnumerator.Context<SourceSplitBase> enumCtx2 =
                createSingleReaderEnumeratorContext();
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum2 =
                sourcePhase2.restoreEnumerator(
                        enumCtx2, enumSerializer.deserialize(checkpoint1EnumBytes));
        AtomicBoolean pauseAfterFirstSnapshotReport = new AtomicBoolean(false);
        SourceReader<SeaTunnelRow, SourceSplitBase> reader2 =
                createWiredSingleReader(
                        sourcePhase2, enum2, enumCtx2, pauseAfterFirstSnapshotReport);
        try {
            reader2.open();
            enum2.open();
            enum2.addSplitsBack(deserializeSplits(splitSerializer, checkpoint1SplitBytes), 0);
            enum2.run();
            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(
                            () -> {
                                reader2.pollNext(collector);
                                Assertions.assertTrue(pauseAfterFirstSnapshotReport.get());
                            });

            PendingSplitsState state2 = enum2.snapshotState(2L);
            HybridPendingSplitsState hybridState2 = (HybridPendingSplitsState) state2;
            Assertions.assertFalse(hybridState2.getSnapshotPhaseState().isAssignerCompleted());
            Assertions.assertEquals(
                    1, hybridState2.getIncrementalPhaseState().getRemainingSplits().size());
            Assertions.assertEquals(
                    Collections.singleton(TableId.parse(fullTableA)),
                    hybridState2.getIncrementalPhaseState().getAssignedTables());
            List<SourceSplitBase> readerSplits2 = reader2.snapshotState(2L);
            checkpoint2EnumBytes = enumSerializer.serialize(state2);
            checkpoint2SplitBytes = serializeSplits(splitSerializer, readerSplits2);
        } finally {
            reader2.close();
            enum2.close();
        }

        // B:0 falls inside B's already-completed first snapshot split range (-inf, 3), so it can
        // only arrive via binlog replay after restore 2; B:201 falls in the pending second split.
        executeSql("INSERT INTO " + fullTableA + " VALUES (103)");
        executeSql("INSERT INTO " + fullTableB + " VALUES (0), (201)");

        SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> sourcePhase3 =
                createInitialMySqlCdcSource(bothTables, "6658-6658");
        SourceSplitEnumerator.Context<SourceSplitBase> enumCtx3 =
                createSingleReaderEnumeratorContext();
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum3 =
                sourcePhase3.restoreEnumerator(
                        enumCtx3, enumSerializer.deserialize(checkpoint2EnumBytes));
        SourceReader<SeaTunnelRow, SourceSplitBase> reader3 =
                createWiredSingleReader(sourcePhase3, enum3, enumCtx3, null);
        try {
            reader3.open();
            enum3.open();
            enum3.addSplitsBack(deserializeSplits(splitSerializer, checkpoint2SplitBytes), 0);
            enum3.run();

            awaitExpectedRecords(
                    reader3,
                    collector,
                    emittedRecords,
                    Arrays.asList(
                            fullTableB + ":0",
                            fullTableB + ":1",
                            fullTableB + ":2",
                            fullTableB + ":3",
                            fullTableB + ":4",
                            fullTableA + ":102",
                            fullTableA + ":103",
                            fullTableB + ":201"));

            executeSql("INSERT INTO " + fullTableA + " VALUES (104)");
            executeSql("INSERT INTO " + fullTableB + " VALUES (202)");
            executeSql("INSERT INTO " + fullTableA + " VALUES (105)");
            executeSql("INSERT INTO " + fullTableB + " VALUES (203)");
            executeSql("INSERT INTO " + fullTableA + " VALUES (999)");
            executeSql("INSERT INTO " + fullTableB + " VALUES (999)");

            awaitExpectedRecords(
                    reader3,
                    collector,
                    emittedRecords,
                    Arrays.asList(fullTableA + ":999", fullTableB + ":999"));

            HybridPendingSplitsState state3 = (HybridPendingSplitsState) enum3.snapshotState(3L);
            Assertions.assertTrue(state3.getIncrementalPhaseState().getRemainingSplits().isEmpty());

            List<String> expectedA =
                    Arrays.asList(1, 2, 3, 101, 102, 103, 104, 105, 999).stream()
                            .map(id -> fullTableA + ":" + id)
                            .sorted()
                            .collect(Collectors.toList());
            List<String> expectedB =
                    Arrays.asList(0, 1, 2, 3, 4, 201, 202, 203, 999).stream()
                            .map(id -> fullTableB + ":" + id)
                            .sorted()
                            .collect(Collectors.toList());
            List<String> actualA =
                    emittedRecords.stream()
                            .filter(r -> r.startsWith(fullTableA + ":"))
                            .sorted()
                            .collect(Collectors.toList());
            List<String> actualB =
                    emittedRecords.stream()
                            .filter(r -> r.startsWith(fullTableB + ":"))
                            .sorted()
                            .collect(Collectors.toList());
            Assertions.assertEquals(expectedA, actualA);
            Assertions.assertEquals(expectedB, actualB);
        } finally {
            reader3.close();
            enum3.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void testTimestampModeRegroupingWithLongTransactionPreservesAddedTableEvents()
            throws Exception {
        String fullTableA = MYSQL_DATABASE + ".restore_ts_a";
        String fullTableB = MYSQL_DATABASE + ".restore_ts_b";
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + fullTableA);
            statement.execute("DROP TABLE IF EXISTS " + fullTableB);
            statement.execute("CREATE TABLE " + fullTableA + " (id INT PRIMARY KEY)");
            statement.execute("CREATE TABLE " + fullTableB + " (id INT PRIMARY KEY)");
        }

        long targetTsSec;
        long targetTsMs;
        byte[] checkpoint1EnumBytes;
        List<byte[]> checkpoint1SplitBytes;
        byte[] checkpoint2EnumBytes;
        List<byte[]> checkpoint2SplitBytes;
        Serializer<PendingSplitsState> enumSerializer;
        Serializer<SourceSplitBase> splitSerializer;

        // Open a real uncommitted transaction on table A before targetTsSec so that when it commits
        // after B:3, A:4 appears later in physical binlog order with a WRITE_ROWS timestamp < T.
        try (Connection longTxConnection = getJdbcConnection();
                Statement longTxStatement = longTxConnection.createStatement()) {
            longTxConnection.setAutoCommit(false);
            longTxStatement.execute("INSERT INTO " + fullTableA + " VALUES (4)");
            long afterLongTxInsertSec = queryMySqlUnixTimestamp();

            long nowSec = afterLongTxInsertSec;
            while (nowSec < afterLongTxInsertSec + 2) {
                Thread.sleep(200L);
                nowSec = queryMySqlUnixTimestamp();
            }
            targetTsSec = nowSec;
            targetTsMs = targetTsSec * 1000L;

            executeSql("INSERT INTO " + fullTableB + " VALUES (1)");
            executeSql("INSERT INTO " + fullTableA + " VALUES (2)");

            // Phase 1: start table A in timestamp mode at targetTsMs and checkpoint after A:2.
            List<String> phase1Records = Collections.synchronizedList(new ArrayList<>());
            Collector<SeaTunnelRow> phase1Collector = createRecordingCollector(phase1Records);
            SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> sourcePhase1 =
                    createTimestampMySqlCdcSource(
                            Collections.singletonList(fullTableA), "6660-6660", targetTsMs);
            enumSerializer = sourcePhase1.getEnumeratorStateSerializer();
            splitSerializer = sourcePhase1.getSplitSerializer();
            SourceSplitEnumerator.Context<SourceSplitBase> enumCtx1 =
                    createSingleReaderEnumeratorContext();
            SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum1 =
                    sourcePhase1.createEnumerator(enumCtx1);
            SourceReader<SeaTunnelRow, SourceSplitBase> reader1 =
                    createWiredSingleReader(sourcePhase1, enum1, enumCtx1, null);
            try {
                reader1.open();
                enum1.open();
                enum1.run();
                awaitExpectedRecords(
                        reader1,
                        phase1Collector,
                        phase1Records,
                        Collections.singletonList(fullTableA + ":2"));
                Assertions.assertEquals(
                        Collections.singletonList(fullTableA + ":2"),
                        new ArrayList<>(phase1Records));
                PendingSplitsState state1 = enum1.snapshotState(1L);
                List<SourceSplitBase> readerSplits1 = reader1.snapshotState(1L);
                Assertions.assertEquals(1, readerSplits1.size());
                checkpoint1EnumBytes = enumSerializer.serialize(state1);
                checkpoint1SplitBytes = serializeSplits(splitSerializer, readerSplits1);
            } finally {
                reader1.close();
                enum1.close();
            }

            // Commit B:3 and then the long-running A:4 transaction.
            executeSql("INSERT INTO " + fullTableB + " VALUES (3)");
            longTxConnection.commit();

            // Phase 2: resume table A from its concrete offset, consume A:4 (ts < targetTsSec), and
            // checkpoint A's split whose recorded binlog offset now has ts_sec < targetTsSec.
            List<String> phase2Records = Collections.synchronizedList(new ArrayList<>());
            Collector<SeaTunnelRow> phase2Collector = createRecordingCollector(phase2Records);
            SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> sourcePhase2 =
                    createTimestampMySqlCdcSource(
                            Collections.singletonList(fullTableA), "6661-6661", targetTsMs);
            SourceSplitEnumerator.Context<SourceSplitBase> enumCtx2 =
                    createSingleReaderEnumeratorContext();
            SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum2 =
                    sourcePhase2.restoreEnumerator(
                            enumCtx2, enumSerializer.deserialize(checkpoint1EnumBytes));
            SourceReader<SeaTunnelRow, SourceSplitBase> reader2 =
                    createWiredSingleReader(sourcePhase2, enum2, enumCtx2, null);
            try {
                reader2.open();
                enum2.open();
                enum2.addSplitsBack(deserializeSplits(splitSerializer, checkpoint1SplitBytes), 0);
                enum2.run();
                awaitExpectedRecords(
                        reader2,
                        phase2Collector,
                        phase2Records,
                        Collections.singletonList(fullTableA + ":4"));
                Assertions.assertEquals(
                        Collections.singletonList(fullTableA + ":4"),
                        new ArrayList<>(phase2Records));
                PendingSplitsState state2 = enum2.snapshotState(2L);
                List<SourceSplitBase> readerSplits2 = reader2.snapshotState(2L);
                Assertions.assertEquals(1, readerSplits2.size());
                BinlogOffset tableACheckpointOffset =
                        (BinlogOffset) readerSplits2.get(0).asIncrementalSplit().getStartupOffset();
                Assertions.assertTrue(
                        tableACheckpointOffset.getTimestamp() > 0
                                && tableACheckpointOffset.getTimestamp() < targetTsSec,
                        "Expected long-tx checkpoint offset timestamp < "
                                + targetTsSec
                                + ", actual="
                                + tableACheckpointOffset);
                checkpoint2EnumBytes = enumSerializer.serialize(state2);
                checkpoint2SplitBytes = serializeSplits(splitSerializer, readerSplits2);
            } finally {
                reader2.close();
                enum2.close();
            }
        }

        // Checkpoint with A's returned split queued in remainingSplits before adding table B.
        byte[] checkpoint3EnumBytes;
        SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> sourceQueue =
                createTimestampMySqlCdcSource(
                        Collections.singletonList(fullTableA), "6662-6662", targetTsMs);
        SourceSplitEnumerator.Context<SourceSplitBase> enumCtxQueue =
                createSingleReaderEnumeratorContext();
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enumQueue =
                sourceQueue.restoreEnumerator(
                        enumCtxQueue, enumSerializer.deserialize(checkpoint2EnumBytes));
        try {
            enumQueue.open();
            enumQueue.addSplitsBack(deserializeSplits(splitSerializer, checkpoint2SplitBytes), 0);
            PendingSplitsState queuedState = enumQueue.snapshotState(3L);
            IncrementalPhaseState queuedIncrementalState = (IncrementalPhaseState) queuedState;
            Assertions.assertEquals(1, queuedIncrementalState.getRemainingSplits().size());
            checkpoint3EnumBytes = enumSerializer.serialize(queuedState);
        } finally {
            enumQueue.close();
        }

        executeSql("INSERT INTO " + fullTableA + " VALUES (6)");
        executeSql("INSERT INTO " + fullTableB + " VALUES (7)");
        executeSql("INSERT INTO " + fullTableA + " VALUES (10)");

        // Phase 3: restore with both table A and newly added table B; regrouping must keep the
        // timestamp placeholder as shared start so B:1 and B:3 are not skipped while A keeps its
        // concrete checkpoint fence.
        List<String> phase3Records = Collections.synchronizedList(new ArrayList<>());
        Collector<SeaTunnelRow> phase3Collector = createRecordingCollector(phase3Records);
        SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> sourcePhase3 =
                createTimestampMySqlCdcSource(
                        Arrays.asList(fullTableA, fullTableB), "6663-6663", targetTsMs);
        SourceSplitEnumerator.Context<SourceSplitBase> enumCtx3 =
                createSingleReaderEnumeratorContext();
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum3 =
                sourcePhase3.restoreEnumerator(
                        enumCtx3, enumSerializer.deserialize(checkpoint3EnumBytes));
        SourceReader<SeaTunnelRow, SourceSplitBase> reader3 =
                createWiredSingleReader(sourcePhase3, enum3, enumCtx3, null);
        try {
            reader3.open();
            enum3.open();
            enum3.run();
            awaitExpectedRecords(
                    reader3,
                    phase3Collector,
                    phase3Records,
                    Arrays.asList(
                            fullTableB + ":1",
                            fullTableB + ":3",
                            fullTableA + ":6",
                            fullTableB + ":7",
                            fullTableA + ":10"));

            IncrementalPhaseState finalState = (IncrementalPhaseState) enum3.snapshotState(4L);
            Assertions.assertTrue(finalState.getRemainingSplits().isEmpty());

            List<String> actualA =
                    phase3Records.stream()
                            .filter(r -> r.startsWith(fullTableA + ":"))
                            .sorted()
                            .collect(Collectors.toList());
            List<String> actualB =
                    phase3Records.stream()
                            .filter(r -> r.startsWith(fullTableB + ":"))
                            .sorted()
                            .collect(Collectors.toList());
            Assertions.assertEquals(Arrays.asList(fullTableA + ":10", fullTableA + ":6"), actualA);
            Assertions.assertEquals(
                    Arrays.asList(fullTableB + ":1", fullTableB + ":3", fullTableB + ":7"),
                    actualB);
        } finally {
            reader3.close();
            enum3.close();
        }
    }

    @SuppressWarnings("unchecked")
    private static Collector<SeaTunnelRow> createRecordingCollector(List<String> emittedRecords) {
        Collector<SeaTunnelRow> collector = Mockito.mock(Collector.class);
        Mockito.when(collector.getCheckpointLock()).thenReturn(emittedRecords);
        Mockito.doAnswer(
                        invocation -> {
                            SeaTunnelRow row = invocation.getArgument(0);
                            emittedRecords.add(row.getTableId() + ":" + row.getField(0));
                            return null;
                        })
                .when(collector)
                .collect(Mockito.any(SeaTunnelRow.class));
        return collector;
    }

    private long queryMySqlUnixTimestamp() throws SQLException {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery("SELECT UNIX_TIMESTAMP()")) {
            Assertions.assertTrue(rs.next());
            return rs.getLong(1);
        }
    }

    private SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState>
            createTimestampMySqlCdcSource(
                    List<String> capturedTables, String serverId, long startupTimestampMs) {
        MySqlIncrementalSourceFactory sourceFactory = new MySqlIncrementalSourceFactory();
        Map<String, Object> options = new HashMap<>();
        options.put(ConnectorCommonOptions.PLUGIN_NAME.key(), sourceFactory.factoryIdentifier());
        options.put("url", MYSQL_CONTAINER.getJdbcUrl());
        options.put("username", MYSQL_USER_NAME);
        options.put("password", MYSQL_USER_PASSWORD);
        options.put("table-names", capturedTables);
        options.put("server-id", serverId);
        options.put("startup.mode", "timestamp");
        options.put("startup.timestamp", startupTimestampMs);
        options.put("stop.mode", "never");
        options.put("exactly_once", true);
        options.put("incremental.parallelism", 1);
        return sourceFactory
                .<SeaTunnelRow, SourceSplitBase, PendingSplitsState>restoreSource(
                        new TableSourceFactoryContext(
                                ReadonlyConfig.fromMap(options), getClass().getClassLoader()),
                        Collections.emptyList())
                .createSource();
    }

    private SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState>
            createInitialMySqlCdcSource(List<String> capturedTables, String serverId) {
        MySqlIncrementalSourceFactory sourceFactory = new MySqlIncrementalSourceFactory();
        Map<String, Object> options = new HashMap<>();
        options.put(ConnectorCommonOptions.PLUGIN_NAME.key(), sourceFactory.factoryIdentifier());
        options.put("url", MYSQL_CONTAINER.getJdbcUrl());
        options.put("username", MYSQL_USER_NAME);
        options.put("password", MYSQL_USER_PASSWORD);
        options.put("table-names", capturedTables);
        options.put("server-id", serverId);
        options.put("startup.mode", "initial");
        options.put("stop.mode", "never");
        options.put("exactly_once", true);
        options.put("incremental.parallelism", 1);
        options.put("snapshot.split.size", 2);
        return sourceFactory
                .<SeaTunnelRow, SourceSplitBase, PendingSplitsState>restoreSource(
                        new TableSourceFactoryContext(
                                ReadonlyConfig.fromMap(options), getClass().getClassLoader()),
                        Collections.emptyList())
                .createSource();
    }

    @SuppressWarnings("unchecked")
    private static SourceSplitEnumerator.Context<SourceSplitBase>
            createSingleReaderEnumeratorContext() {
        SourceSplitEnumerator.Context<SourceSplitBase> enumContext =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(enumContext.currentParallelism()).thenReturn(1);
        Mockito.when(enumContext.registeredReaders()).thenReturn(Collections.singleton(0));
        return enumContext;
    }

    private static SourceReader<SeaTunnelRow, SourceSplitBase> createWiredSingleReader(
            SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> source,
            SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enumerator,
            SourceSplitEnumerator.Context<SourceSplitBase> enumContext,
            AtomicBoolean pauseAfterFirstSnapshotReport)
            throws Exception {
        SourceReader.Context readerContext =
                Mockito.mock(SourceReader.Context.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(readerContext.getIndexOfSubtask()).thenReturn(0);
        Mockito.when(readerContext.getBoundedness()).thenReturn(source.getBoundedness());
        Mockito.doAnswer(
                        invocation -> {
                            if (pauseAfterFirstSnapshotReport == null
                                    || !pauseAfterFirstSnapshotReport.get()) {
                                enumerator.handleSplitRequest(0);
                            }
                            return null;
                        })
                .when(readerContext)
                .sendSplitRequest();
        Mockito.doAnswer(
                        invocation -> {
                            SourceEvent event = invocation.getArgument(0);
                            enumerator.handleSourceEvent(0, event);
                            if (pauseAfterFirstSnapshotReport != null
                                    && event instanceof CompletedSnapshotSplitsReportEvent) {
                                pauseAfterFirstSnapshotReport.set(true);
                            }
                            return null;
                        })
                .when(readerContext)
                .sendSourceEventToEnumerator(Mockito.any(SourceEvent.class));
        SourceReader<SeaTunnelRow, SourceSplitBase> reader = source.createReader(readerContext);
        Mockito.doAnswer(
                        invocation -> {
                            reader.addSplits(Collections.singletonList(invocation.getArgument(1)));
                            return null;
                        })
                .when(enumContext)
                .assignSplit(Mockito.anyInt(), Mockito.any(SourceSplitBase.class));
        Mockito.doAnswer(
                        invocation -> {
                            reader.handleSourceEvent(invocation.getArgument(1));
                            return null;
                        })
                .when(enumContext)
                .sendEventToSourceReader(Mockito.anyInt(), Mockito.any(SourceEvent.class));
        Mockito.doAnswer(
                        invocation -> {
                            reader.handleNoMoreSplits();
                            return null;
                        })
                .when(enumContext)
                .signalNoMoreSplits(Mockito.anyInt());
        return reader;
    }

    private static void awaitExpectedRecords(
            SourceReader<SeaTunnelRow, SourceSplitBase> reader,
            Collector<SeaTunnelRow> collector,
            List<String> emittedRecords,
            List<String> requiredRecords) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () -> {
                            reader.pollNext(collector);
                            for (String expected : requiredRecords) {
                                Assertions.assertTrue(
                                        emittedRecords.contains(expected),
                                        "Missing " + expected + ", actual=" + emittedRecords);
                            }
                        });
    }

    private static List<byte[]> serializeSplits(
            Serializer<SourceSplitBase> serializer, List<SourceSplitBase> splits) throws Exception {
        List<byte[]> serialized = new ArrayList<>(splits.size());
        for (SourceSplitBase split : splits) {
            serialized.add(serializer.serialize(split));
        }
        return serialized;
    }

    private static List<SourceSplitBase> deserializeSplits(
            Serializer<SourceSplitBase> serializer, List<byte[]> serializedSplits)
            throws Exception {
        List<SourceSplitBase> splits = new ArrayList<>(serializedSplits.size());
        for (byte[] bytes : serializedSplits) {
            splits.add(serializer.deserialize(bytes));
        }
        return splits;
    }

    private Connection getJdbcConnection() throws SQLException {
        return DriverManager.getConnection(
                MYSQL_CONTAINER.getJdbcUrl(),
                MYSQL_CONTAINER.getUsername(),
                MYSQL_CONTAINER.getPassword());
    }

    private List<List<Object>> query(String sql) {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery(sql)) {
            List<List<Object>> result = new ArrayList<>();
            int columnCount = resultSet.getMetaData().getColumnCount();
            while (resultSet.next()) {
                ArrayList<Object> objects = new ArrayList<>();
                for (int i = 1; i <= columnCount; i++) {
                    objects.add(resultSet.getObject(i));
                }
                result.add(objects);
            }
            return result;
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private void executeSql(String sql) {
        try (Connection connection = getJdbcConnection()) {
            connection.createStatement().execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private void clearTable(String database, String tableName) {
        executeSql("truncate table " + database + "." + tableName);
    }

    /**
     * Waits until the target job reaches the expected terminal or running state.
     *
     * @param container test container hosting the job
     * @param jobId target job id
     * @param expectedStatus expected status string from REST polling
     */
    private void awaitJobStatus(TestContainer container, long jobId, String expectedStatus) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        container.getJobStatus(String.valueOf(jobId))));
    }

    /**
     * Waits until the target job exposes at least the required number of completed checkpoints.
     *
     * @param container test container hosting the job
     * @param jobId target job id
     * @param expectedCompletedCheckpoints minimum completed checkpoint count
     */
    private void awaitCompletedCheckpointCountAtLeast(
            TestContainer container, long jobId, long expectedCompletedCheckpoints) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        container.getCompletedCheckpointCount(String.valueOf(jobId))
                                                >= expectedCompletedCheckpoints));
    }

    private void awaitSourceAndSinkConsistent(
            String database, String sourceTable, String sinkTable) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(getSourceQuerySQL(database, sourceTable)),
                                        query(getSinkQuerySQL(database, sinkTable))));
    }

    private void createAppendOnlySinkTable(String database, String sourceTable, String sinkTable) {
        executeSql("DROP TABLE IF EXISTS " + database + "." + sinkTable);
        executeSql(
                "CREATE TABLE "
                        + database
                        + "."
                        + sinkTable
                        + " LIKE "
                        + database
                        + "."
                        + sourceTable);
    }

    /**
     * Adds a primary key on the replicated id column to make a duplicate CDC event fail in the
     * append-only sink table.
     *
     * @param database target database
     * @param tableName target sink table
     */
    private void addPrimaryKeyOnId(String database, String tableName) {
        executeSql("ALTER TABLE " + database + "." + tableName + " ADD PRIMARY KEY (id)");
    }

    /**
     * Drops the temporary primary key so the restored pipeline can replay duplicate source rows
     * again.
     *
     * @param database target database
     * @param tableName target sink table
     */
    private void dropPrimaryKey(String database, String tableName) {
        executeSql("ALTER TABLE " + database + "." + tableName + " DROP PRIMARY KEY");
    }

    private long getRowCountById(String database, String tableName, int id) {
        List<List<Object>> result =
                query("select count(*) from " + database + "." + tableName + " where id = " + id);
        Object value = result.get(0).get(0);
        return value instanceof Number
                ? ((Number) value).longValue()
                : Long.parseLong(String.valueOf(value));
    }

    private void insertCheckpointRestoreRows(String database, String tableName, int... ids) {
        for (int id : ids) {
            insertCheckpointRestoreRow(database, tableName, id);
        }
    }

    private void insertCheckpointRestoreRow(String database, String tableName, int id) {
        executeSql(
                "INSERT INTO "
                        + database
                        + "."
                        + tableName
                        + " ( id, f_binary, f_blob, f_long_varbinary, f_longblob, f_tinyblob, f_varbinary, f_smallint,\n"
                        + "                                         f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer,\n"
                        + "                                         f_integer_unsigned, f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double,\n"
                        + "                                         f_double_precision, f_longtext, f_mediumtext, f_text, f_tinytext, f_varchar, f_date, f_datetime,\n"
                        + "                                         f_timestamp, f_bit1, f_bit64, f_char, f_enum, f_mediumblob, f_long_varchar, f_real, f_time,\n"
                        + "                                         f_tinyint, f_tinyint_unsigned, f_json, f_year )\n"
                        + "VALUES ( "
                        + id
                        + ", 0x61626374000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000,\n"
                        + "         0x68656C6C6F, 0x18000000789C0BC9C82C5600A244859CFCBC7485B2C4A2A4CCBCC4A24A00697308D4, NULL,\n"
                        + "         0x74696E79626C6F62, 0x48656C6C6F20776F726C64, 12345, 54321, 123456, 654321, 1234567, 7654321, 1234567, 7654321,\n"
                        + "         "
                        + (123456789L + id)
                        + ", 987654321, 123, 789, 12.34, 56.78, 90.12, 'This is a long text field', 'This is a medium text field',\n"
                        + "         'checkpoint-restore-row-"
                        + id
                        + "', 'This is a tiny text field', 'checkpoint-restore-varchar-"
                        + id
                        + "', '2022-04-27', '2022-04-27 14:30:00',\n"
                        + "         '2023-04-27 11:08:40', 1, b'0101010101010101010101010101010101010101010101010101010101010101', 'C', 'enum2',\n"
                        + "         0x1B000000789C0BC9C82C5600A24485DCD494CCD25C85A49CFC2485B4CCD49C140083FF099A, 'This is a long varchar field',\n"
                        + "         12.345, '14:30:00', -128, 255, '{ \"key\": \"value\", \"id\": "
                        + id
                        + " }', "
                        + (2000 + id)
                        + " )");
    }

    private String getSourceQuerySQL(String database, String tableName) {
        return String.format(SOURCE_SQL_TEMPLATE, database, tableName);
    }

    private String getSinkQuerySQL(String database, String tableName) {
        return String.format(SINK_SQL_TEMPLATE, database, tableName);
    }

    @Override
    @AfterAll
    public void tearDown() {
        if (MYSQL_CONTAINER != null) {
            MYSQL_CONTAINER.close();
        }
    }
}
