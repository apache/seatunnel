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

        // Rotate to a fresh binlog file before opening the long-running transactions so Phase 3's
        // timestamp-based seek starts mid-GTID-history (exercising GTID prefix-length mismatch).
        executeSql("FLUSH BINARY LOGS");

        // Open THREE real uncommitted transactions before targetTsSec:
        //  1) longTxA4: table A row 4 -> commits before checkpoint 2 (checkpointed with ts < T).
        //  2) longTxA5: table A row 5 -> commits AFTER checkpoint 2 (ts < T, MUST be emitted
        // once!).
        //  3) longTxB9: table B row 9 -> commits AFTER B:1 and B:3 (ts < T, MUST stay filtered even
        //     after table B enters pure binlog phase!).
        // Plus B:8 committed directly before targetTsSec (ts < T, MUST stay filtered).
        executeSql("INSERT INTO " + fullTableB + " VALUES (8)");
        try (Connection longTxA4Connection = getJdbcConnection();
                Statement longTxA4Statement = longTxA4Connection.createStatement();
                Connection longTxA5Connection = getJdbcConnection();
                Statement longTxA5Statement = longTxA5Connection.createStatement();
                Connection longTxB9Connection = getJdbcConnection();
                Statement longTxB9Statement = longTxB9Connection.createStatement()) {
            longTxA4Connection.setAutoCommit(false);
            longTxA5Connection.setAutoCommit(false);
            longTxB9Connection.setAutoCommit(false);
            longTxA4Statement.execute("INSERT INTO " + fullTableA + " VALUES (4)");
            longTxA5Statement.execute("INSERT INTO " + fullTableA + " VALUES (5)");
            longTxB9Statement.execute("INSERT INTO " + fullTableB + " VALUES (9)");
            long afterLongTxInsertSec = queryMySqlUnixTimestamp();

            long nowSec = afterLongTxInsertSec;
            long deadlineMillis = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
            while (nowSec < afterLongTxInsertSec + 2) {
                Assertions.assertTrue(
                        System.currentTimeMillis() < deadlineMillis,
                        "Timed out waiting for MySQL UNIX_TIMESTAMP() to advance past "
                                + (afterLongTxInsertSec + 2));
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

            // Commit B:3, then the pre-T long transaction B:9 (so it lands after B:1 & B:3 in
            // physical binlog order), and then A:4. Keep longTxA5 open until AFTER checkpoint 2!
            executeSql("INSERT INTO " + fullTableB + " VALUES (3)");
            longTxB9Connection.commit();
            longTxA4Connection.commit();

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
                org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit
                        checkpointSplit2 = readerSplits2.get(0).asIncrementalSplit();
                BinlogOffset tableACheckpointOffset =
                        (BinlogOffset) checkpointSplit2.getStartupOffset();
                Assertions.assertTrue(
                        tableACheckpointOffset.getTimestamp() > 0
                                && tableACheckpointOffset.getTimestamp() < targetTsSec,
                        "Expected long-tx checkpoint offset timestamp < "
                                + targetTsSec
                                + ", actual="
                                + tableACheckpointOffset);
                Assertions.assertFalse(
                        checkpointSplit2.getEmittedBoundaryTables().isEmpty(),
                        "Expected emitted boundary provenance on table A checkpoint split");
                checkpoint2EnumBytes = enumSerializer.serialize(state2);
                checkpoint2SplitBytes = serializeSplits(splitSerializer, readerSplits2);
            } finally {
                reader2.close();
                enum2.close();
            }

            // Now commit the second pre-T long transaction on table A AFTER checkpoint 2 so A:5
            // has WRITE_ROWS timestamp < targetTsSec and physical position strictly after A:4.
            longTxA5Connection.commit();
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

        // Phase 3: restore with both table A and newly added table B; regrouping must keep the
        // timestamp placeholder as shared start so B:1 and B:3 are not skipped while A keeps its
        // concrete checkpoint fence. Await A:5 before inserting post-T rows so we directly assert
        // A:5's actual binlog offset timestamp is < targetTsSec.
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
                    Arrays.asList(fullTableB + ":1", fullTableB + ":3", fullTableA + ":5"));

            List<SourceSplitBase> afterA5Splits = reader3.snapshotState(4L);
            Assertions.assertEquals(1, afterA5Splits.size());
            BinlogOffset a5Offset =
                    (BinlogOffset) afterA5Splits.get(0).asIncrementalSplit().getStartupOffset();
            Assertions.assertTrue(
                    a5Offset.getTimestamp() > 0 && a5Offset.getTimestamp() < targetTsSec,
                    "Expected A:5 emitted binlog offset timestamp < "
                            + targetTsSec
                            + ", actual="
                            + a5Offset);

            executeSql("INSERT INTO " + fullTableA + " VALUES (6)");
            executeSql("INSERT INTO " + fullTableB + " VALUES (7)");
            executeSql("INSERT INTO " + fullTableA + " VALUES (10)");

            awaitExpectedRecords(
                    reader3,
                    phase3Collector,
                    phase3Records,
                    Arrays.asList(fullTableA + ":6", fullTableB + ":7", fullTableA + ":10"));

            IncrementalPhaseState finalState = (IncrementalPhaseState) enum3.snapshotState(5L);
            Assertions.assertTrue(finalState.getRemainingSplits().isEmpty());

            List<String> snapshotRecords = new ArrayList<>(phase3Records);
            Assertions.assertEquals(
                    0,
                    Collections.frequency(snapshotRecords, fullTableA + ":2"),
                    "A:2 before checkpoint 1 must not replay: " + snapshotRecords);
            Assertions.assertEquals(
                    0,
                    Collections.frequency(snapshotRecords, fullTableA + ":4"),
                    "A:4 already emitted at checkpoint 2 must not replay: " + snapshotRecords);
            Assertions.assertEquals(
                    1,
                    Collections.frequency(snapshotRecords, fullTableA + ":5"),
                    "A:5 (pre-T long tx committed after checkpoint 2) must be emitted once: "
                            + snapshotRecords);
            Assertions.assertEquals(
                    1,
                    Collections.frequency(snapshotRecords, fullTableA + ":6"),
                    snapshotRecords.toString());
            Assertions.assertEquals(
                    1,
                    Collections.frequency(snapshotRecords, fullTableA + ":10"),
                    snapshotRecords.toString());
            Assertions.assertEquals(
                    1,
                    Collections.frequency(snapshotRecords, fullTableB + ":1"),
                    snapshotRecords.toString());
            Assertions.assertEquals(
                    1,
                    Collections.frequency(snapshotRecords, fullTableB + ":3"),
                    snapshotRecords.toString());
            Assertions.assertEquals(
                    1,
                    Collections.frequency(snapshotRecords, fullTableB + ":7"),
                    snapshotRecords.toString());
            Assertions.assertEquals(
                    0,
                    Collections.frequency(snapshotRecords, fullTableB + ":8"),
                    "B:8 committed before targetTs must stay filtered: " + snapshotRecords);
            Assertions.assertEquals(
                    0,
                    Collections.frequency(snapshotRecords, fullTableB + ":9"),
                    "B:9 (pre-T long tx committed after B:1/B:3) must stay filtered: "
                            + snapshotRecords);
            Assertions.assertEquals(
                    6, snapshotRecords.size(), "Unexpected Phase 3 records: " + snapshotRecords);
        } finally {
            reader3.close();
            enum3.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    void testScaleDownRegroupingDoesNotReplayLastCheckpointedRecord(boolean exactlyOnce)
            throws Exception {
        String suffix = exactlyOnce ? "eo" : "alo";
        String fullTableA = MYSQL_DATABASE + ".restore_sd_" + suffix + "_a";
        String fullTableB = MYSQL_DATABASE + ".restore_sd_" + suffix + "_b";
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + fullTableA);
            statement.execute("DROP TABLE IF EXISTS " + fullTableB);
            statement.execute("CREATE TABLE " + fullTableA + " (id INT PRIMARY KEY)");
            statement.execute("CREATE TABLE " + fullTableB + " (id INT PRIMARY KEY)");
            statement.execute("INSERT INTO " + fullTableA + " VALUES (0)");
            statement.execute("INSERT INTO " + fullTableB + " VALUES (0)");
        }

        List<String> capturedTables = Arrays.asList(fullTableA, fullTableB);
        String serverIdPhase1 = exactlyOnce ? "6670-6671" : "6674-6675";
        String serverIdPhase2 = exactlyOnce ? "6672-6672" : "6676-6676";

        // Phase 1: run with incremental.parallelism = 2 so table A and table B progress on
        // separate incremental splits, checkpoint B at B:1 and A at A:4 (strictly later).
        SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> sourcePhase1 =
                createInitialMySqlCdcSource(capturedTables, serverIdPhase1, exactlyOnce, 2);
        Serializer<PendingSplitsState> enumSerializer = sourcePhase1.getEnumeratorStateSerializer();
        Serializer<SourceSplitBase> splitSerializer = sourcePhase1.getSplitSerializer();

        SourceSplitEnumerator.Context<SourceSplitBase> enumCtx1 =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(enumCtx1.currentParallelism()).thenReturn(2);
        Mockito.when(enumCtx1.registeredReaders())
                .thenReturn(new java.util.LinkedHashSet<>(Arrays.asList(0, 1)));
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum1 =
                sourcePhase1.createEnumerator(enumCtx1);

        List<String> reader0Records = Collections.synchronizedList(new ArrayList<>());
        List<String> reader1Records = Collections.synchronizedList(new ArrayList<>());
        Collector<SeaTunnelRow> collector0 = createRecordingCollector(reader0Records);
        Collector<SeaTunnelRow> collector1 = createRecordingCollector(reader1Records);

        Map<Integer, SourceReader<SeaTunnelRow, SourceSplitBase>> readers = new HashMap<>();
        java.util.Queue<Runnable> pendingCallbacks =
                new java.util.concurrent.ConcurrentLinkedQueue<>();
        SourceReader<SeaTunnelRow, SourceSplitBase> reader0 =
                createWiredIndexedReader(sourcePhase1, enum1, 0, pendingCallbacks);
        SourceReader<SeaTunnelRow, SourceSplitBase> reader1 =
                createWiredIndexedReader(sourcePhase1, enum1, 1, pendingCallbacks);
        readers.put(0, reader0);
        readers.put(1, reader1);
        Mockito.doAnswer(
                        invocation -> {
                            int subtaskId = invocation.getArgument(0);
                            SourceSplitBase split = invocation.getArgument(1);
                            pendingCallbacks.add(
                                    () ->
                                            readers.get(subtaskId)
                                                    .addSplits(Collections.singletonList(split)));
                            return null;
                        })
                .when(enumCtx1)
                .assignSplit(Mockito.anyInt(), Mockito.any(SourceSplitBase.class));
        Mockito.doAnswer(
                        invocation -> {
                            int subtaskId = invocation.getArgument(0);
                            SourceEvent event = invocation.getArgument(1);
                            pendingCallbacks.add(
                                    () -> readers.get(subtaskId).handleSourceEvent(event));
                            return null;
                        })
                .when(enumCtx1)
                .sendEventToSourceReader(Mockito.anyInt(), Mockito.any(SourceEvent.class));
        Mockito.doAnswer(
                        invocation -> {
                            int subtaskId = invocation.getArgument(0);
                            pendingCallbacks.add(() -> readers.get(subtaskId).handleNoMoreSplits());
                            return null;
                        })
                .when(enumCtx1)
                .signalNoMoreSplits(Mockito.anyInt());

        byte[] checkpointEnumBytes;
        List<byte[]> checkpointSplitBytes;
        try {
            reader0.open();
            reader1.open();
            enum1.open();
            enum1.run();

            // Drain initial snapshot seed rows (A:0 and B:0), complete the snapshot-phase
            // checkpoint barrier required at parallelism > 1, and wait until both readers
            // hold their respective incremental splits (one per table).
            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(
                            () -> {
                                Runnable callback;
                                while ((callback = pendingCallbacks.poll()) != null) {
                                    callback.run();
                                }
                                reader0.pollNext(collector0);
                                reader1.pollNext(collector1);
                                while ((callback = pendingCallbacks.poll()) != null) {
                                    callback.run();
                                }
                                List<String> combined = new ArrayList<>();
                                combined.addAll(reader0Records);
                                combined.addAll(reader1Records);
                                Assertions.assertTrue(combined.contains(fullTableA + ":0"));
                                Assertions.assertTrue(combined.contains(fullTableB + ":0"));
                                enum1.snapshotState(0L);
                                enum1.notifyCheckpointComplete(0L);
                                while ((callback = pendingCallbacks.poll()) != null) {
                                    callback.run();
                                }
                                List<SourceSplitBase> s0 = reader0.snapshotState(0L);
                                List<SourceSplitBase> s1 = reader1.snapshotState(0L);
                                Assertions.assertEquals(1, s0.size());
                                Assertions.assertEquals(1, s1.size());
                                Assertions.assertTrue(s0.get(0).isIncrementalSplit());
                                Assertions.assertTrue(s1.get(0).isIncrementalSplit());
                            });

            // Identify which reader owns table A's incremental split and which owns table B's
            // incremental split (snapshot assignment order can differ from incremental order).
            TableId tableIdA = TableId.parse(fullTableA);
            boolean reader0OwnsA =
                    reader0.snapshotState(0L)
                            .get(0)
                            .asIncrementalSplit()
                            .getTableIds()
                            .contains(tableIdA);
            SourceReader<SeaTunnelRow, SourceSplitBase> readerA = reader0OwnsA ? reader0 : reader1;
            SourceReader<SeaTunnelRow, SourceSplitBase> readerB = reader0OwnsA ? reader1 : reader0;
            Collector<SeaTunnelRow> collectorA = reader0OwnsA ? collector0 : collector1;
            Collector<SeaTunnelRow> collectorB = reader0OwnsA ? collector1 : collector0;
            List<String> recordsA = reader0OwnsA ? reader0Records : reader1Records;
            List<String> recordsB = reader0OwnsA ? reader1Records : reader0Records;

            // Ensure both readers have transitioned to their incremental splits and consume B:1.
            executeSql("INSERT INTO " + fullTableB + " VALUES (1)");
            awaitExpectedRecords(
                    readerB, collectorB, recordsB, Collections.singletonList(fullTableB + ":1"));
            List<SourceSplitBase> splitsB = readerB.snapshotState(1L);
            Assertions.assertEquals(1, splitsB.size());
            Assertions.assertTrue(splitsB.get(0).isIncrementalSplit());
            Assertions.assertFalse(
                    splitsB.get(0).asIncrementalSplit().getEmittedBoundaryTables().isEmpty());

            // Advance table A strictly past B:1 (write A:2, B:3, A:4 while readerB is paused).
            executeSql("INSERT INTO " + fullTableA + " VALUES (2)");
            executeSql("INSERT INTO " + fullTableB + " VALUES (3)");
            executeSql("INSERT INTO " + fullTableA + " VALUES (4)");
            awaitExpectedRecords(
                    readerA,
                    collectorA,
                    recordsA,
                    Arrays.asList(fullTableA + ":2", fullTableA + ":4"));
            List<SourceSplitBase> splitsA = readerA.snapshotState(1L);
            Assertions.assertEquals(1, splitsA.size());
            Assertions.assertTrue(splitsA.get(0).isIncrementalSplit());
            Assertions.assertFalse(
                    splitsA.get(0).asIncrementalSplit().getEmittedBoundaryTables().isEmpty());

            Runnable trailingCallback;
            while ((trailingCallback = pendingCallbacks.poll()) != null) {
                trailingCallback.run();
            }
            PendingSplitsState state1 = enum1.snapshotState(1L);
            List<SourceSplitBase> allSplits = new ArrayList<>();
            allSplits.addAll(splitsA);
            allSplits.addAll(splitsB);
            checkpointEnumBytes = enumSerializer.serialize(state1);
            checkpointSplitBytes = serializeSplits(splitSerializer, allSplits);
        } finally {
            reader0.close();
            reader1.close();
            enum1.close();
        }

        // Write post-checkpoint records and end sentinels.
        executeSql("INSERT INTO " + fullTableA + " VALUES (5)");
        executeSql("INSERT INTO " + fullTableB + " VALUES (6)");
        executeSql("INSERT INTO " + fullTableA + " VALUES (9)");
        executeSql("INSERT INTO " + fullTableB + " VALUES (9)");

        // Phase 2: scale down to incremental.parallelism = 1; regrouping starts from B:1's
        // offset and must NOT replay A:4 (or B:1 / A:2) in either exactly_once=true or false.
        List<String> phase2Records = Collections.synchronizedList(new ArrayList<>());
        Collector<SeaTunnelRow> phase2Collector = createRecordingCollector(phase2Records);
        SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> sourcePhase2 =
                createInitialMySqlCdcSource(capturedTables, serverIdPhase2, exactlyOnce, 1);
        SourceSplitEnumerator.Context<SourceSplitBase> enumCtx2 =
                createSingleReaderEnumeratorContext();
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum2 =
                sourcePhase2.restoreEnumerator(
                        enumCtx2, enumSerializer.deserialize(checkpointEnumBytes));
        SourceReader<SeaTunnelRow, SourceSplitBase> reader2 =
                createWiredSingleReader(sourcePhase2, enum2, enumCtx2, null);
        try {
            reader2.open();
            enum2.open();
            enum2.addSplitsBack(deserializeSplits(splitSerializer, checkpointSplitBytes), 0);
            enum2.run();
            awaitExpectedRecords(
                    reader2,
                    phase2Collector,
                    phase2Records,
                    Arrays.asList(
                            fullTableB + ":3",
                            fullTableA + ":5",
                            fullTableB + ":6",
                            fullTableA + ":9",
                            fullTableB + ":9"));

            List<String> snapshotRecords = new ArrayList<>(phase2Records);
            String mode = "exactlyOnce=" + exactlyOnce + ", records=" + snapshotRecords;
            Assertions.assertEquals(
                    0, Collections.frequency(snapshotRecords, fullTableB + ":1"), mode);
            Assertions.assertEquals(
                    0, Collections.frequency(snapshotRecords, fullTableA + ":2"), mode);
            Assertions.assertEquals(
                    0, Collections.frequency(snapshotRecords, fullTableA + ":4"), mode);
            Assertions.assertEquals(
                    1, Collections.frequency(snapshotRecords, fullTableB + ":3"), mode);
            Assertions.assertEquals(
                    1, Collections.frequency(snapshotRecords, fullTableA + ":5"), mode);
            Assertions.assertEquals(
                    1, Collections.frequency(snapshotRecords, fullTableB + ":6"), mode);
            Assertions.assertEquals(
                    1, Collections.frequency(snapshotRecords, fullTableA + ":9"), mode);
            Assertions.assertEquals(
                    1, Collections.frequency(snapshotRecords, fullTableB + ":9"), mode);
            Assertions.assertEquals(5, snapshotRecords.size(), mode);
        } finally {
            reader2.close();
            enum2.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void testTimestampModeThreeStepRestartWithMixedGtidPrefixesPreservesAllChanges()
            throws Exception {
        String fullTableA = MYSQL_DATABASE + ".restore_ts3_a";
        String fullTableB = MYSQL_DATABASE + ".restore_ts3_b";
        String fullTableC = MYSQL_DATABASE + ".restore_ts3_c";
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + fullTableA);
            statement.execute("DROP TABLE IF EXISTS " + fullTableB);
            statement.execute("DROP TABLE IF EXISTS " + fullTableC);
            statement.execute("CREATE TABLE " + fullTableA + " (id INT PRIMARY KEY)");
            statement.execute("CREATE TABLE " + fullTableB + " (id INT PRIMARY KEY)");
            statement.execute("CREATE TABLE " + fullTableC + " (id INT PRIMARY KEY)");
            // Seed pre-rotation transactions so the rotated binlog file starts mid-GTID-history
            // (producing a truncated GTID prefix when opened via timestamp seek).
            statement.execute("INSERT INTO " + fullTableA + " VALUES (900)");
            statement.execute("INSERT INTO " + fullTableB + " VALUES (900)");
        }
        executeSql("FLUSH BINARY LOGS");
        long afterFlushSec = queryMySqlUnixTimestamp();
        long nowSec = afterFlushSec;
        long deadlineMillis = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
        while (nowSec < afterFlushSec + 2) {
            Assertions.assertTrue(
                    System.currentTimeMillis() < deadlineMillis,
                    "Timed out waiting for MySQL UNIX_TIMESTAMP() to advance");
            Thread.sleep(200L);
            nowSec = queryMySqlUnixTimestamp();
        }
        long targetTsMs = nowSec * 1000L;

        // Seed post-T rows in the rotated binlog file.
        executeSql("INSERT INTO " + fullTableA + " VALUES (1)");
        executeSql("INSERT INTO " + fullTableB + " VALUES (1)");

        List<String> phase1Tables = Arrays.asList(fullTableA, fullTableB);
        SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> sourcePhase1 =
                createTimestampMySqlCdcSource(phase1Tables, "6680-6681", targetTsMs, 2);
        Serializer<PendingSplitsState> enumSerializer = sourcePhase1.getEnumeratorStateSerializer();
        Serializer<SourceSplitBase> splitSerializer = sourcePhase1.getSplitSerializer();

        // Phase 1: parallelism=2, tables [A, B], startup.mode=timestamp -> consume A:1 and B:1.
        byte[] cp1EnumBytes;
        List<byte[]> cp1SplitBytes;
        SourceSplitEnumerator.Context<SourceSplitBase> enumCtx1 =
                createParallelEnumeratorContext(2);
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum1 =
                sourcePhase1.createEnumerator(enumCtx1);
        List<String> p1r0Records = Collections.synchronizedList(new ArrayList<>());
        List<String> p1r1Records = Collections.synchronizedList(new ArrayList<>());
        Collector<SeaTunnelRow> p1c0 = createRecordingCollector(p1r0Records);
        Collector<SeaTunnelRow> p1c1 = createRecordingCollector(p1r1Records);
        java.util.Queue<Runnable> p1Callbacks = new java.util.concurrent.ConcurrentLinkedQueue<>();
        Map<Integer, SourceReader<SeaTunnelRow, SourceSplitBase>> p1Readers = new HashMap<>();
        SourceReader<SeaTunnelRow, SourceSplitBase> p1r0 =
                createWiredIndexedReader(sourcePhase1, enum1, 0, p1Callbacks);
        SourceReader<SeaTunnelRow, SourceSplitBase> p1r1 =
                createWiredIndexedReader(sourcePhase1, enum1, 1, p1Callbacks);
        p1Readers.put(0, p1r0);
        p1Readers.put(1, p1r1);
        wireParallelEnumeratorContext(enumCtx1, p1Readers, p1Callbacks);
        try {
            p1r0.open();
            p1r1.open();
            enum1.open();
            enum1.run();
            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(
                            () -> {
                                drainCallbacks(p1Callbacks);
                                p1r0.pollNext(p1c0);
                                p1r1.pollNext(p1c1);
                                drainCallbacks(p1Callbacks);
                                List<String> all = new ArrayList<>(p1r0Records);
                                all.addAll(p1r1Records);
                                Assertions.assertTrue(all.contains(fullTableA + ":1"));
                                Assertions.assertTrue(all.contains(fullTableB + ":1"));
                            });
            List<SourceSplitBase> splits1 = new ArrayList<>();
            splits1.addAll(p1r0.snapshotState(1L));
            splits1.addAll(p1r1.snapshotState(1L));
            Assertions.assertEquals(2, splits1.size());
            cp1EnumBytes = enumSerializer.serialize(enum1.snapshotState(1L));
            cp1SplitBytes = serializeSplits(splitSerializer, splits1);
        } finally {
            p1r0.close();
            p1r1.close();
            enum1.close();
        }

        // Phase 2: add table C at parallelism=2 via direct restore. Table C joins one of the
        // restored splits at its concrete checkpoint offset (preserving single-restore offset
        // semantics), while both splits already carry full :1- GTID prefixes seeded from
        // PREVIOUS_GTIDS during Phase 1's timestamp seek.
        List<String> allTables = Arrays.asList(fullTableA, fullTableB, fullTableC);
        SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> sourcePhase2 =
                createTimestampMySqlCdcSource(allTables, "6682-6683", targetTsMs, 2);
        SourceSplitEnumerator.Context<SourceSplitBase> enumCtx2 =
                createParallelEnumeratorContext(2);
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum2 =
                sourcePhase2.restoreEnumerator(enumCtx2, enumSerializer.deserialize(cp1EnumBytes));
        List<String> p2r0Records = Collections.synchronizedList(new ArrayList<>());
        List<String> p2r1Records = Collections.synchronizedList(new ArrayList<>());
        Collector<SeaTunnelRow> p2c0 = createRecordingCollector(p2r0Records);
        Collector<SeaTunnelRow> p2c1 = createRecordingCollector(p2r1Records);
        java.util.Queue<Runnable> p2Callbacks = new java.util.concurrent.ConcurrentLinkedQueue<>();
        Map<Integer, SourceReader<SeaTunnelRow, SourceSplitBase>> p2Readers = new HashMap<>();
        SourceReader<SeaTunnelRow, SourceSplitBase> p2r0 =
                createWiredIndexedReader(sourcePhase2, enum2, 0, p2Callbacks);
        SourceReader<SeaTunnelRow, SourceSplitBase> p2r1 =
                createWiredIndexedReader(sourcePhase2, enum2, 1, p2Callbacks);
        p2Readers.put(0, p2r0);
        p2Readers.put(1, p2r1);
        wireParallelEnumeratorContext(enumCtx2, p2Readers, p2Callbacks);

        String singleTable;
        String pairedTable;
        byte[] cp2EnumBytes;
        List<byte[]> cp2SplitBytes;
        try {
            p2r0.open();
            p2r1.open();
            enum2.open();
            enum2.addSplitsBack(deserializeSplits(splitSerializer, cp1SplitBytes), 0);
            enum2.run();

            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(
                            () -> {
                                drainCallbacks(p2Callbacks);
                                p2r0.pollNext(p2c0);
                                p2r1.pollNext(p2c1);
                                drainCallbacks(p2Callbacks);
                                Assertions.assertEquals(1, p2r0.snapshotState(20L).size());
                                Assertions.assertEquals(1, p2r1.snapshotState(20L).size());
                            });

            IncrementalSplit r0SplitInit = p2r0.snapshotState(20L).get(0).asIncrementalSplit();
            boolean r0HasC = r0SplitInit.getTableIds().contains(TableId.parse(fullTableC));
            SourceReader<SeaTunnelRow, SourceSplitBase> shortReader = r0HasC ? p2r0 : p2r1;
            SourceReader<SeaTunnelRow, SourceSplitBase> fullReader = r0HasC ? p2r1 : p2r0;
            Collector<SeaTunnelRow> shortCollector = r0HasC ? p2c0 : p2c1;
            Collector<SeaTunnelRow> fullCollector = r0HasC ? p2c1 : p2c0;
            List<String> shortRecords = r0HasC ? p2r0Records : p2r1Records;
            List<String> fullRecords = r0HasC ? p2r1Records : p2r0Records;

            IncrementalSplit fullInitSplit =
                    fullReader.snapshotState(20L).get(0).asIncrementalSplit();
            Assertions.assertEquals(1, fullInitSplit.getTableIds().size());
            singleTable = fullInitSplit.getTableIds().get(0).toString();
            pairedTable = singleTable.equals(fullTableA) ? fullTableB : fullTableA;

            // Advance the full-prefix reader to singleTable:2 and pause it there.
            executeSql("INSERT INTO " + singleTable + " VALUES (2)");
            awaitExpectedRecords(
                    fullReader,
                    fullCollector,
                    fullRecords,
                    Collections.singletonList(singleTable + ":2"));
            List<SourceSplitBase> fullSplitsCp2 = fullReader.snapshotState(2L);
            BinlogOffset fullOffsetCp2 =
                    (BinlogOffset) fullSplitsCp2.get(0).asIncrementalSplit().getStartupOffset();

            // Write singleTable:3 (unconsumed by fullReader!) plus pairedTable & C rows so
            // shortReader advances strictly past singleTable:3 before Phase 3 scale-down.
            executeSql("INSERT INTO " + singleTable + " VALUES (3)");
            executeSql("INSERT INTO " + pairedTable + " VALUES (2)");
            executeSql("INSERT INTO " + fullTableC + " VALUES (1)");
            executeSql("INSERT INTO " + pairedTable + " VALUES (3)");
            executeSql("INSERT INTO " + fullTableC + " VALUES (2)");
            awaitExpectedRecords(
                    shortReader,
                    shortCollector,
                    shortRecords,
                    Arrays.asList(
                            pairedTable + ":2",
                            fullTableC + ":1",
                            pairedTable + ":3",
                            fullTableC + ":2"));
            List<SourceSplitBase> shortSplitsCp2 = shortReader.snapshotState(2L);
            BinlogOffset shortOffsetCp2 =
                    (BinlogOffset) shortSplitsCp2.get(0).asIncrementalSplit().getStartupOffset();

            // Directly assert PREVIOUS_GTIDS seeded the full GTID prefix (:1-) during Phase 1's
            // timestamp seek and both Phase 2 splits preserve comparable full prefixes.
            Assertions.assertNotNull(fullOffsetCp2.getGtidSet(), fullOffsetCp2.toString());
            Assertions.assertNotNull(shortOffsetCp2.getGtidSet(), shortOffsetCp2.toString());
            Assertions.assertTrue(
                    fullOffsetCp2.getGtidSet().contains(":1-"),
                    "Expected full GTID prefix on single-table split: " + fullOffsetCp2);
            Assertions.assertTrue(
                    shortOffsetCp2.getGtidSet().contains(":1-"),
                    "Expected PREVIOUS_GTIDS to populate full GTID prefix on timestamp-seek split: "
                            + shortOffsetCp2);

            drainCallbacks(p2Callbacks);
            cp2EnumBytes = enumSerializer.serialize(enum2.snapshotState(2L));
            // Place the LATER short-prefix split FIRST so a broken compareTo would select it as
            // shared startupOffset and silently lose singleTable:3.
            List<SourceSplitBase> cp2Splits = new ArrayList<>();
            cp2Splits.addAll(shortSplitsCp2);
            cp2Splits.addAll(fullSplitsCp2);
            cp2SplitBytes = serializeSplits(splitSerializer, cp2Splits);
        } finally {
            p2r0.close();
            p2r1.close();
            enum2.close();
        }

        // Write post-checkpoint-2 rows for all 3 tables.
        executeSql("INSERT INTO " + singleTable + " VALUES (4)");
        executeSql("INSERT INTO " + pairedTable + " VALUES (4)");
        executeSql("INSERT INTO " + fullTableC + " VALUES (3)");

        // Phase 3: restore Checkpoint 2 at BOTH parallelism=2 and parallelism=1 and assert
        // singleTable:3 is delivered exactly once with zero duplicates and zero pre-T leaks.
        for (int restoreParallelism : new int[] {2, 1}) {
            String serverId = restoreParallelism == 2 ? "6684-6685" : "6686-6686";
            SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> sourcePhase3 =
                    createTimestampMySqlCdcSource(
                            allTables, serverId, targetTsMs, restoreParallelism);
            List<String> phase3Records = Collections.synchronizedList(new ArrayList<>());
            if (restoreParallelism == 1) {
                Collector<SeaTunnelRow> collector3 = createRecordingCollector(phase3Records);
                SourceSplitEnumerator.Context<SourceSplitBase> enumCtx3 =
                        createSingleReaderEnumeratorContext();
                SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum3 =
                        sourcePhase3.restoreEnumerator(
                                enumCtx3, enumSerializer.deserialize(cp2EnumBytes));
                SourceReader<SeaTunnelRow, SourceSplitBase> reader3 =
                        createWiredSingleReader(sourcePhase3, enum3, enumCtx3, null);
                try {
                    reader3.open();
                    enum3.open();
                    enum3.addSplitsBack(deserializeSplits(splitSerializer, cp2SplitBytes), 0);
                    enum3.run();
                    awaitExpectedRecords(
                            reader3,
                            collector3,
                            phase3Records,
                            Arrays.asList(
                                    singleTable + ":3",
                                    singleTable + ":4",
                                    pairedTable + ":4",
                                    fullTableC + ":3"));
                } finally {
                    reader3.close();
                    enum3.close();
                }
            } else {
                SourceSplitEnumerator.Context<SourceSplitBase> enumCtx3 =
                        createParallelEnumeratorContext(2);
                SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum3 =
                        sourcePhase3.restoreEnumerator(
                                enumCtx3, enumSerializer.deserialize(cp2EnumBytes));
                Collector<SeaTunnelRow> c0 = createRecordingCollector(phase3Records);
                Collector<SeaTunnelRow> c1 = createRecordingCollector(phase3Records);
                java.util.Queue<Runnable> p3Callbacks =
                        new java.util.concurrent.ConcurrentLinkedQueue<>();
                Map<Integer, SourceReader<SeaTunnelRow, SourceSplitBase>> p3Readers =
                        new HashMap<>();
                SourceReader<SeaTunnelRow, SourceSplitBase> r0 =
                        createWiredIndexedReader(sourcePhase3, enum3, 0, p3Callbacks);
                SourceReader<SeaTunnelRow, SourceSplitBase> r1 =
                        createWiredIndexedReader(sourcePhase3, enum3, 1, p3Callbacks);
                p3Readers.put(0, r0);
                p3Readers.put(1, r1);
                wireParallelEnumeratorContext(enumCtx3, p3Readers, p3Callbacks);
                try {
                    r0.open();
                    r1.open();
                    enum3.open();
                    enum3.addSplitsBack(deserializeSplits(splitSerializer, cp2SplitBytes), 0);
                    enum3.run();
                    Awaitility.await()
                            .atMost(2, TimeUnit.MINUTES)
                            .untilAsserted(
                                    () -> {
                                        drainCallbacks(p3Callbacks);
                                        r0.pollNext(c0);
                                        r1.pollNext(c1);
                                        drainCallbacks(p3Callbacks);
                                        Assertions.assertTrue(
                                                phase3Records.contains(singleTable + ":3"),
                                                phase3Records.toString());
                                        Assertions.assertTrue(
                                                phase3Records.contains(singleTable + ":4"),
                                                phase3Records.toString());
                                        Assertions.assertTrue(
                                                phase3Records.contains(pairedTable + ":4"),
                                                phase3Records.toString());
                                        Assertions.assertTrue(
                                                phase3Records.contains(fullTableC + ":3"),
                                                phase3Records.toString());
                                    });
                } finally {
                    r0.close();
                    r1.close();
                    enum3.close();
                }
            }

            List<String> snapshot = new ArrayList<>(phase3Records);
            String ctx = "restoreParallelism=" + restoreParallelism + ", records=" + snapshot;
            Assertions.assertEquals(1, Collections.frequency(snapshot, singleTable + ":3"), ctx);
            Assertions.assertEquals(1, Collections.frequency(snapshot, singleTable + ":4"), ctx);
            Assertions.assertEquals(1, Collections.frequency(snapshot, pairedTable + ":4"), ctx);
            Assertions.assertEquals(1, Collections.frequency(snapshot, fullTableC + ":3"), ctx);
            Assertions.assertEquals(4, snapshot.size(), ctx);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void testGtidGapInPreviousGtidsRestorePreservesLateGapTransaction() throws Exception {
        String fullTable = MYSQL_DATABASE + ".restore_gtid_gap";
        String serverUuid;
        long baseSeq;
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + fullTable);
            statement.execute("CREATE TABLE " + fullTable + " (id INT PRIMARY KEY)");
            try (ResultSet rs = statement.executeQuery("SELECT @@server_uuid")) {
                Assertions.assertTrue(rs.next());
                serverUuid = rs.getString(1);
            }
            String executed;
            try (ResultSet rs = statement.executeQuery("SELECT @@gtid_executed")) {
                Assertions.assertTrue(rs.next());
                executed = rs.getString(1);
            }
            io.debezium.connector.mysql.GtidSet.UUIDSet uuidSet =
                    new io.debezium.connector.mysql.GtidSet(executed).forServerWithId(serverUuid);
            Assertions.assertNotNull(uuidSet, "Expected GTID_EXECUTED for server " + serverUuid);
            baseSeq =
                    uuidSet.getIntervals().stream()
                            .mapToLong(io.debezium.connector.mysql.GtidSet.Interval::getEnd)
                            .max()
                            .orElseThrow(IllegalStateException::new);
        }

        long gapTx10 = baseSeq + 1;
        long gapTx11 = baseSeq + 2;
        long gapTx12 = baseSeq + 3;
        long outOfOrderTx13 = baseSeq + 4;
        boolean gap10Filled = false;
        boolean gap11Filled = false;
        boolean gap12Filled = false;
        try {
            // Commit tx+4 out of order BEFORE rotating the binlog so the rotated file starts with
            // PREVIOUS_GTIDS containing a real gap (baseSeq+1..baseSeq+3 missing before baseSeq+4).
            try (Connection connection = getJdbcConnection();
                    Statement statement = connection.createStatement()) {
                try {
                    statement.execute(
                            "SET GTID_NEXT = '" + serverUuid + ":" + outOfOrderTx13 + "'");
                    statement.execute("INSERT INTO " + fullTable + " VALUES (13)");
                } finally {
                    statement.execute("SET GTID_NEXT = 'AUTOMATIC'");
                }
                statement.execute("FLUSH BINARY LOGS");
            }

            long afterFlushSec = queryMySqlUnixTimestamp();
            long nowSec = afterFlushSec;
            long deadlineMillis = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
            while (nowSec < afterFlushSec + 2) {
                Assertions.assertTrue(
                        System.currentTimeMillis() < deadlineMillis,
                        "Timed out waiting for MySQL UNIX_TIMESTAMP() to advance");
                Thread.sleep(200L);
                nowSec = queryMySqlUnixTimestamp();
            }
            long targetTsMs = nowSec * 1000L;

            // Commit gap transactions baseSeq+1 (id=10) and baseSeq+2 (id=11), leaving baseSeq+3
            // still open as an unconsumed GTID gap.
            try (Connection connection = getJdbcConnection();
                    Statement statement = connection.createStatement()) {
                try {
                    statement.execute("SET GTID_NEXT = '" + serverUuid + ":" + gapTx10 + "'");
                    statement.execute("INSERT INTO " + fullTable + " VALUES (10)");
                    gap10Filled = true;
                    statement.execute("SET GTID_NEXT = '" + serverUuid + ":" + gapTx11 + "'");
                    statement.execute("INSERT INTO " + fullTable + " VALUES (11)");
                    gap11Filled = true;
                } finally {
                    statement.execute("SET GTID_NEXT = 'AUTOMATIC'");
                }
            }

            List<String> tables = Collections.singletonList(fullTable);
            SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> source1 =
                    createTimestampMySqlCdcSource(tables, "6690-6690", targetTsMs, 1);
            Serializer<PendingSplitsState> enumSerializer = source1.getEnumeratorStateSerializer();
            Serializer<SourceSplitBase> splitSerializer = source1.getSplitSerializer();

            byte[] cp1EnumBytes;
            List<byte[]> cp1SplitBytes;
            List<String> phase1Records = Collections.synchronizedList(new ArrayList<>());
            Collector<SeaTunnelRow> collector1 = createRecordingCollector(phase1Records);
            SourceSplitEnumerator.Context<SourceSplitBase> enumCtx1 =
                    createSingleReaderEnumeratorContext();
            SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum1 =
                    source1.createEnumerator(enumCtx1);
            SourceReader<SeaTunnelRow, SourceSplitBase> reader1 =
                    createWiredSingleReader(source1, enum1, enumCtx1, null);
            try {
                reader1.open();
                enum1.open();
                enum1.run();
                awaitExpectedRecords(
                        reader1,
                        collector1,
                        phase1Records,
                        Arrays.asList(fullTable + ":10", fullTable + ":11"));
                List<SourceSplitBase> splits1 = reader1.snapshotState(1L);
                Assertions.assertEquals(1, splits1.size());
                BinlogOffset cp1Offset =
                        (BinlogOffset) splits1.get(0).asIncrementalSplit().getStartupOffset();
                Assertions.assertNotNull(cp1Offset.getGtidSet(), cp1Offset.toString());
                Assertions.assertTrue(
                        cp1Offset.getGtidSet().contains(":" + outOfOrderTx13),
                        "Expected PREVIOUS_GTIDS gap entry :"
                                + outOfOrderTx13
                                + " in checkpoint offset: "
                                + cp1Offset);
                cp1EnumBytes = enumSerializer.serialize(enum1.snapshotState(1L));
                cp1SplitBytes = serializeSplits(splitSerializer, splits1);
            } finally {
                reader1.close();
                enum1.close();
            }

            // Fill the remaining gap transaction baseSeq+3 (id=12) and commit the next transaction
            // baseSeq+5 (id=14) before restoring from Checkpoint 1.
            try (Connection connection = getJdbcConnection();
                    Statement statement = connection.createStatement()) {
                try {
                    statement.execute("SET GTID_NEXT = '" + serverUuid + ":" + gapTx12 + "'");
                    statement.execute("INSERT INTO " + fullTable + " VALUES (12)");
                    gap12Filled = true;
                } finally {
                    statement.execute("SET GTID_NEXT = 'AUTOMATIC'");
                }
                statement.execute("INSERT INTO " + fullTable + " VALUES (14)");
            }

            SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> source2 =
                    createTimestampMySqlCdcSource(tables, "6691-6691", targetTsMs, 1);
            List<String> phase2Records = Collections.synchronizedList(new ArrayList<>());
            Collector<SeaTunnelRow> collector2 = createRecordingCollector(phase2Records);
            SourceSplitEnumerator.Context<SourceSplitBase> enumCtx2 =
                    createSingleReaderEnumeratorContext();
            SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enum2 =
                    source2.restoreEnumerator(enumCtx2, enumSerializer.deserialize(cp1EnumBytes));
            SourceReader<SeaTunnelRow, SourceSplitBase> reader2 =
                    createWiredSingleReader(source2, enum2, enumCtx2, null);
            try {
                reader2.open();
                enum2.open();
                enum2.addSplitsBack(deserializeSplits(splitSerializer, cp1SplitBytes), 0);
                enum2.run();
                awaitExpectedRecords(
                        reader2,
                        collector2,
                        phase2Records,
                        Arrays.asList(fullTable + ":12", fullTable + ":14"));
                List<String> snapshot = new ArrayList<>(phase2Records);
                Assertions.assertEquals(
                        1, Collections.frequency(snapshot, fullTable + ":12"), snapshot.toString());
                Assertions.assertEquals(
                        1, Collections.frequency(snapshot, fullTable + ":14"), snapshot.toString());
                Assertions.assertEquals(
                        0, Collections.frequency(snapshot, fullTable + ":11"), snapshot.toString());
                Assertions.assertEquals(2, snapshot.size(), snapshot.toString());
            } finally {
                reader2.close();
                enum2.close();
            }
        } finally {
            // Ensure no unfilled GTID gaps remain on the shared container if the test exits early.
            try (Connection connection = getJdbcConnection();
                    Statement statement = connection.createStatement()) {
                try {
                    if (!gap10Filled) {
                        statement.execute("SET GTID_NEXT = '" + serverUuid + ":" + gapTx10 + "'");
                        statement.execute("BEGIN");
                        statement.execute("COMMIT");
                    }
                    if (!gap11Filled) {
                        statement.execute("SET GTID_NEXT = '" + serverUuid + ":" + gapTx11 + "'");
                        statement.execute("BEGIN");
                        statement.execute("COMMIT");
                    }
                    if (!gap12Filled) {
                        statement.execute("SET GTID_NEXT = '" + serverUuid + ":" + gapTx12 + "'");
                        statement.execute("BEGIN");
                        statement.execute("COMMIT");
                    }
                } finally {
                    statement.execute("SET GTID_NEXT = 'AUTOMATIC'");
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static SourceSplitEnumerator.Context<SourceSplitBase> createParallelEnumeratorContext(
            int parallelism) {
        SourceSplitEnumerator.Context<SourceSplitBase> enumCtx =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(enumCtx.currentParallelism()).thenReturn(parallelism);
        java.util.Set<Integer> readers = new java.util.LinkedHashSet<>();
        for (int i = 0; i < parallelism; i++) {
            readers.add(i);
        }
        Mockito.when(enumCtx.registeredReaders()).thenReturn(readers);
        return enumCtx;
    }

    private static void wireParallelEnumeratorContext(
            SourceSplitEnumerator.Context<SourceSplitBase> enumCtx,
            Map<Integer, SourceReader<SeaTunnelRow, SourceSplitBase>> readers,
            java.util.Queue<Runnable> pendingCallbacks) {
        Mockito.doAnswer(
                        invocation -> {
                            int subtaskId = invocation.getArgument(0);
                            SourceSplitBase split = invocation.getArgument(1);
                            pendingCallbacks.add(
                                    () ->
                                            readers.get(subtaskId)
                                                    .addSplits(Collections.singletonList(split)));
                            return null;
                        })
                .when(enumCtx)
                .assignSplit(Mockito.anyInt(), Mockito.any(SourceSplitBase.class));
        Mockito.doAnswer(
                        invocation -> {
                            int subtaskId = invocation.getArgument(0);
                            SourceEvent event = invocation.getArgument(1);
                            pendingCallbacks.add(
                                    () -> readers.get(subtaskId).handleSourceEvent(event));
                            return null;
                        })
                .when(enumCtx)
                .sendEventToSourceReader(Mockito.anyInt(), Mockito.any(SourceEvent.class));
        Mockito.doAnswer(
                        invocation -> {
                            int subtaskId = invocation.getArgument(0);
                            pendingCallbacks.add(() -> readers.get(subtaskId).handleNoMoreSplits());
                            return null;
                        })
                .when(enumCtx)
                .signalNoMoreSplits(Mockito.anyInt());
    }

    private static void drainCallbacks(java.util.Queue<Runnable> pendingCallbacks) {
        Runnable callback;
        while ((callback = pendingCallbacks.poll()) != null) {
            callback.run();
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
        return createTimestampMySqlCdcSource(capturedTables, serverId, startupTimestampMs, 1);
    }

    private SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState>
            createTimestampMySqlCdcSource(
                    List<String> capturedTables,
                    String serverId,
                    long startupTimestampMs,
                    int incrementalParallelism) {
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
        options.put("incremental.parallelism", incrementalParallelism);
        if (incrementalParallelism > 1) {
            options.put(
                    "debezium",
                    Collections.singletonMap("inconsistent.schema.handling.mode", "skip"));
        }
        return sourceFactory
                .<SeaTunnelRow, SourceSplitBase, PendingSplitsState>restoreSource(
                        new TableSourceFactoryContext(
                                ReadonlyConfig.fromMap(options), getClass().getClassLoader()),
                        Collections.emptyList())
                .createSource();
    }

    private SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState>
            createInitialMySqlCdcSource(List<String> capturedTables, String serverId) {
        return createInitialMySqlCdcSource(capturedTables, serverId, true, 1);
    }

    private SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState>
            createInitialMySqlCdcSource(
                    List<String> capturedTables,
                    String serverId,
                    boolean exactlyOnce,
                    int incrementalParallelism) {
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
        options.put("exactly_once", exactlyOnce);
        options.put("incremental.parallelism", incrementalParallelism);
        options.put("snapshot.split.size", 2);
        if (incrementalParallelism > 1) {
            options.put(
                    "debezium",
                    Collections.singletonMap("inconsistent.schema.handling.mode", "skip"));
        }
        return sourceFactory
                .<SeaTunnelRow, SourceSplitBase, PendingSplitsState>restoreSource(
                        new TableSourceFactoryContext(
                                ReadonlyConfig.fromMap(options), getClass().getClassLoader()),
                        Collections.emptyList())
                .createSource();
    }

    private static SourceReader<SeaTunnelRow, SourceSplitBase> createWiredIndexedReader(
            SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> source,
            SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enumerator,
            int subtaskId,
            java.util.Queue<Runnable> pendingCallbacks)
            throws Exception {
        SourceReader.Context readerContext =
                Mockito.mock(SourceReader.Context.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(readerContext.getIndexOfSubtask()).thenReturn(subtaskId);
        Mockito.when(readerContext.getBoundedness()).thenReturn(source.getBoundedness());
        Mockito.doAnswer(
                        invocation -> {
                            pendingCallbacks.add(() -> enumerator.handleSplitRequest(subtaskId));
                            return null;
                        })
                .when(readerContext)
                .sendSplitRequest();
        Mockito.doAnswer(
                        invocation -> {
                            SourceEvent event = invocation.getArgument(0);
                            pendingCallbacks.add(
                                    () -> enumerator.handleSourceEvent(subtaskId, event));
                            return null;
                        })
                .when(readerContext)
                .sendSourceEventToEnumerator(Mockito.any(SourceEvent.class));
        return source.createReader(readerContext);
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
