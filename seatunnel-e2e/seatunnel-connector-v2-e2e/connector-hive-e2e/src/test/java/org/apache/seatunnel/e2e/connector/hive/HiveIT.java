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

package org.apache.seatunnel.e2e.connector.hive;

import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.ExecConfig;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.MountableFile;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.given;

@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK})
@Slf4j
public class HiveIT extends TestSuiteBase implements TestResource {
    private static final String CREATE_SQL =
            "CREATE TABLE test_hive_sink_on_hdfs"
                    + "("
                    + "    pk_id  BIGINT,"
                    + "    name   STRING,"
                    + "    score  INT"
                    + ")";
    private static final String CREATE_REGEX_DB_A_SQL = "CREATE DATABASE IF NOT EXISTS a";
    private static final String CREATE_REGEX_DB_ABC_SQL = "CREATE DATABASE IF NOT EXISTS abc";
    private static final String CREATE_REGEX_TABLE_1_SQL =
            "CREATE TABLE IF NOT EXISTS a.test_hive_regex_1"
                    + "("
                    + "    pk_id  BIGINT,"
                    + "    name   STRING,"
                    + "    score  INT"
                    + ")";
    private static final String CREATE_REGEX_TABLE_2_SQL =
            "CREATE TABLE IF NOT EXISTS a.test_hive_regex_2"
                    + "("
                    + "    pk_id  BIGINT,"
                    + "    name   STRING,"
                    + "    score  INT"
                    + ")";
    private static final String CREATE_REGEX_TABLE_OTHER_SQL =
            "CREATE TABLE IF NOT EXISTS a.test_hive_regex_other"
                    + "("
                    + "    pk_id  BIGINT,"
                    + "    name   STRING,"
                    + "    score  INT"
                    + ")";
    private static final String CREATE_REGEX_TABLE_NO_MATCH_SQL =
            "CREATE TABLE IF NOT EXISTS a.test_hive_no_match"
                    + "("
                    + "    pk_id  BIGINT,"
                    + "    name   STRING,"
                    + "    score  INT"
                    + ")";
    private static final String CREATE_REGEX_TABLE_IGNORE_SQL =
            "CREATE TABLE IF NOT EXISTS abc.test_hive_regex_ignore"
                    + "("
                    + "    pk_id  BIGINT,"
                    + "    name   STRING,"
                    + "    score  INT"
                    + ")";

    private static final String CREATE_FAILOVER_SQL =
            "CREATE TABLE test_hive_sink_on_hdfs_failover"
                    + "("
                    + "    pk_id  BIGINT,"
                    + "    name   STRING,"
                    + "    score  INT"
                    + ")";

    private static final String CREATE_EMPTY_TEXT_SQL =
            "CREATE TABLE IF NOT EXISTS default.test_hive_empty_text"
                    + "("
                    + "    pk_id  BIGINT,"
                    + "    name   STRING,"
                    + "    score  INT"
                    + ")"
                    + " ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' LINES TERMINATED BY '\\n' STORED AS TEXTFILE";

    private static final String CREATE_EMPTY_PARQUET_SQL =
            "CREATE TABLE IF NOT EXISTS default.test_hive_empty_parquet"
                    + "("
                    + "    pk_id  BIGINT,"
                    + "    name   STRING,"
                    + "    score  INT"
                    + ") STORED AS PARQUET";

    private static final String CREATE_EMPTY_ORC_SQL =
            "CREATE TABLE IF NOT EXISTS default.test_hive_empty_orc"
                    + "("
                    + "    pk_id  BIGINT,"
                    + "    name   STRING,"
                    + "    score  INT,"
                    + "    payload STRUCT<id:INT,binary_flag:STRING,charge:STRING>"
                    + ") STORED AS ORC";

    private static final String CREATE_EMPTY_PARQUET_TARGET_SQL =
            "CREATE TABLE IF NOT EXISTS default.test_hive_empty_parquet_target"
                    + "("
                    + "    pk_id  BIGINT,"
                    + "    name   STRING,"
                    + "    score  INT"
                    + ") STORED AS PARQUET";

    private static final String HMS_HOST = "metastore";
    private static final String HIVE_SERVER_HOST = "hiveserver2";

    private HiveContainer hiveServerContainer;
    private HiveContainer hmsContainer;
    private Connection hiveConnection;
    private String pluginHiveDir = "/tmp/seatunnel/plugins/Hive/lib";

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container -> HiveDependencies.copyTo(container, pluginHiveDir);

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        hmsContainer =
                HiveContainer.hmsStandalone()
                        .withCreateContainerCmdModifier(cmd -> cmd.withName(HMS_HOST))
                        .withNetwork(NETWORK)
                        .withNetworkAliases(HMS_HOST);
        Startables.deepStart(Stream.of(hmsContainer)).join();
        log.info("HMS just started");

        hiveServerContainer =
                HiveContainer.hiveServer()
                        .withNetwork(NETWORK)
                        .withCreateContainerCmdModifier(cmd -> cmd.withName(HIVE_SERVER_HOST))
                        .withNetworkAliases(HIVE_SERVER_HOST)
                        .withFileSystemBind("/tmp/data", "/opt/hive/data")
                        .withEnv(
                                "SERVICE_OPTS",
                                "-Dhive.metastore.uris=thrift://metastore:9083"
                                        + " -Dhive.metastore.warehouse.dir=/opt/hive/data/warehouse"
                                        + " -Dmetastore.warehouse.dir=/opt/hive/data/warehouse")
                        .withEnv("IS_RESUME", "true")
                        .dependsOn(hmsContainer);
        Startables.deepStart(Stream.of(hiveServerContainer)).join();
        log.info("HiveServer2 just started");
        given().ignoreExceptions()
                .await()
                .atMost(360, TimeUnit.SECONDS)
                .pollDelay(Duration.ofSeconds(10L))
                .pollInterval(Duration.ofSeconds(3L))
                .untilAsserted(this::initializeConnection);
        prepareTable();
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {
        if (hmsContainer != null) {
            log.info(hmsContainer.execInContainer("cat", "/tmp/hive/hive.log").getStdout());
            hmsContainer.close();
        }
        if (hiveServerContainer != null) {
            log.info(hiveServerContainer.execInContainer("cat", "/tmp/hive/hive.log").getStdout());
            hiveServerContainer.close();
        }
    }

    private void initializeConnection()
            throws ClassNotFoundException, InstantiationException, IllegalAccessException,
                    SQLException {
        this.hiveConnection = this.hiveServerContainer.getConnection();
    }

    private void prepareTable() throws Exception {
        // Avoid fragile HMS list calls; rely on default database existing in test images
        try (Statement statement = this.hiveConnection.createStatement()) {
            statement.execute(CREATE_SQL);
            statement.execute(CREATE_FAILOVER_SQL);
            statement.execute(CREATE_EMPTY_TEXT_SQL);
            statement.execute(CREATE_EMPTY_PARQUET_SQL);
            statement.execute(CREATE_EMPTY_ORC_SQL);
            statement.execute(CREATE_EMPTY_PARQUET_TARGET_SQL);
            statement.execute(CREATE_REGEX_DB_A_SQL);
            statement.execute(CREATE_REGEX_DB_ABC_SQL);
            statement.execute(CREATE_REGEX_TABLE_1_SQL);
            statement.execute(CREATE_REGEX_TABLE_2_SQL);
            statement.execute(CREATE_REGEX_TABLE_OTHER_SQL);
            statement.execute(CREATE_REGEX_TABLE_NO_MATCH_SQL);
            statement.execute(CREATE_REGEX_TABLE_IGNORE_SQL);
        } catch (Exception exception) {
            log.error(ExceptionUtils.getMessage(exception));
            throw exception;
        }
    }

    private void executeJob(TestContainer container, String job1, String job2)
            throws IOException, InterruptedException {

        Container.ExecResult execResult = container.executeJob(job1);
        Assertions.assertEquals(0, execResult.getExitCode());

        Container.ExecResult readResult = container.executeJob(job2);
        Assertions.assertEquals(0, readResult.getExitCode());
    }

    @TestTemplate
    public void testFakeSinkHive(TestContainer container) throws Exception {
        executeJob(container, "/fake_to_hive.conf", "/hive_to_assert.conf");
    }

    @TestTemplate
    public void testFakeSinkHiveWithMetastoreFailover(TestContainer container) throws Exception {
        executeJob(
                container,
                "/fake_to_hive_metastore_uri_failover.conf",
                "/hive_to_assert_metastore_uri_failover.conf");
    }

    @TestTemplate
    public void testHiveSourceEmptyTextTable(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob("/hive_empty_text_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testHiveSourceEmptyOrcTable(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob("/hive_empty_orc_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSingleParquetFileSplit(TestContainer container) throws Exception {
        String source = "test_hive_parquet_split";
        String target = "test_hive_parquet_split_result";
        String location = "/opt/hive/data/warehouse/" + source;
        java.nio.file.Path file = Files.createTempFile("hive-parquet-split-", ".parquet");
        try (Statement statement = hiveConnection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS default." + source);
            statement.execute("DROP TABLE IF EXISTS default." + target);
            try {
                MessageType schema =
                        MessageTypeParser.parseMessageType(
                                "message fixture { required int64 id; required binary name (UTF8); }");
                try (ParquetWriter<Group> writer =
                        ExampleParquetWriter.builder(new Path(file.toUri()))
                                .withType(schema)
                                .withRowGroupSize(8192)
                                .withDictionaryEncoding(false)
                                .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                                .build()) {
                    for (int id = 0; id < 20000; id++) {
                        writer.write(
                                new SimpleGroup(schema)
                                        .append("id", (long) id)
                                        .append("name", "value-" + id));
                    }
                }
                try (ParquetFileReader reader =
                        ParquetFileReader.open(
                                HadoopInputFile.fromPath(
                                        new Path(file.toUri()), new Configuration()))) {
                    Assertions.assertTrue(reader.getFooter().getBlocks().size() > 4);
                }
                statement.execute(
                        "CREATE TABLE default."
                                + source
                                + " (id BIGINT, name STRING) STORED AS PARQUET LOCATION '"
                                + location
                                + "'");
                // The bind-mounted warehouse is not writable by the image's default user.
                Container.ExecResult mkdir =
                        hiveServerContainer.execInContainer(
                                ExecConfig.builder()
                                        .user("root")
                                        .command(
                                                new String[] {
                                                    "mkdir", "-p", "-m", "0755", location
                                                })
                                        .build());
                Assertions.assertEquals(0, mkdir.getExitCode(), mkdir.getStderr());
                hiveServerContainer.copyFileToContainer(
                        MountableFile.forHostPath(file), location + "/single.parquet");
                statement.execute(
                        "CREATE TABLE default."
                                + target
                                + " (id BIGINT, name STRING) STORED AS ORC");
                Container.ExecResult result =
                        container.executeJob("/hive_parquet_split_to_hive.conf");
                Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
                try (ResultSet rows =
                        statement.executeQuery(
                                "SELECT id, name FROM default." + target + " ORDER BY id")) {
                    for (int id = 0; id < 20000; id++) {
                        Assertions.assertTrue(rows.next(), "Missing row " + id);
                        Assertions.assertEquals(id, rows.getLong(1));
                        Assertions.assertEquals("value-" + id, rows.getString(2));
                    }
                    Assertions.assertFalse(rows.next(), "Unexpected duplicate rows");
                }
            } finally {
                statement.execute("DROP TABLE IF EXISTS default." + target);
                statement.execute("DROP TABLE IF EXISTS default." + source);
            }
        } finally {
            Files.deleteIfExists(file);
        }
    }

    @TestTemplate
    public void testHiveSourceEmptyParquetTableToHive(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob("/hive_empty_parquet_to_hive.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testHiveSourceWholeDatabaseUseRegex(TestContainer container) throws Exception {
        Container.ExecResult exec1 = container.executeJob("/regex/fake_to_hive_regex_1.conf");
        Assertions.assertEquals(0, exec1.getExitCode());
        Container.ExecResult exec2 = container.executeJob("/regex/fake_to_hive_regex_2.conf");
        Assertions.assertEquals(0, exec2.getExitCode());
        Container.ExecResult execOther =
                container.executeJob("/regex/fake_to_hive_regex_other.conf");
        Assertions.assertEquals(0, execOther.getExitCode());
        Container.ExecResult execNoMatch =
                container.executeJob("/regex/fake_to_hive_regex_no_match.conf");
        Assertions.assertEquals(0, execNoMatch.getExitCode());
        Container.ExecResult exec3 = container.executeJob("/regex/fake_to_hive_regex_ignore.conf");
        Assertions.assertEquals(0, exec3.getExitCode());

        Container.ExecResult readResult =
                container.executeJob("/regex/hive_regex_db_to_assert.conf");
        Assertions.assertEquals(0, readResult.getExitCode());
        // Verify root-level regex discovery also works
        Container.ExecResult readResultRoot =
                container.executeJob("/regex/hive_regex_db_to_assert_root.conf");
        Assertions.assertEquals(0, readResultRoot.getExitCode());

        // Verify regex pattern matching a subset of tables in the same database
        Container.ExecResult readResultPattern =
                container.executeJob("/regex/hive_regex_table_pattern_to_assert.conf");
        Assertions.assertEquals(0, readResultPattern.getExitCode());

        // Verify regex matching with escaped dot wildcard (e.g. "test_hive_regex_.*")
        Container.ExecResult readResultPrefix =
                container.executeJob("/regex/hive_regex_table_prefix_to_assert.conf");
        Assertions.assertEquals(0, readResultPrefix.getExitCode());
    }

    @TestTemplate
    @Disabled(
            "[HDFS/COS/OSS/S3] is not available in CI, if you want to run this test, please set up your own environment in the test case file, hadoop_hive_conf_path_local and ip below}")
    public void testFakeSinkHiveOnHDFS(TestContainer container) throws Exception {
        // TODO Add the test case for Hive on HDFS
    }

    @TestTemplate
    @Disabled(
            "[HDFS/COS/OSS/S3] is not available in CI, if you want to run this test, please set up your own environment in the test case file, hadoop_hive_conf_path_local and ip below}")
    public void testFakeSinkHiveOnS3(TestContainer container) throws Exception {
        executeJob(container, "/fake_to_hive_on_s3.conf", "/hive_on_s3_to_assert.conf");
    }

    @TestTemplate
    @Disabled(
            "[HDFS/COS/OSS/S3] is not available in CI, if you want to run this test, please set up your own environment in the test case file, hadoop_hive_conf_path_local and ip below}")
    public void testFakeSinkHiveOnOSS(TestContainer container) throws Exception {
        executeJob(container, "/fake_to_hive_on_oss.conf", "/hive_on_oss_to_assert.conf");
    }

    @TestTemplate
    @Disabled(
            "[HDFS/COS/OSS/S3] is not available in CI, if you want to run this test, please set up your own environment in the test case file, hadoop_hive_conf_path_local and ip below}")
    public void testFakeSinkHiveOnCos(TestContainer container) throws Exception {
        executeJob(container, "/fake_to_hive_on_cos.conf", "/hive_on_cos_to_assert.conf");
    }

    @TestTemplate
    public void testAutoTableCreationCreateWhenNotExist(TestContainer container) throws Exception {
        executeJob(
                container,
                "/auto_table_creation/fake_to_hive_create_when_not_exist.conf",
                "/auto_table_creation/hive_auto_create_to_assert.conf");
    }

    @TestTemplate
    public void testAutoTableCreationRecreateSchema(TestContainer container) throws Exception {
        executeJob(
                container,
                "/auto_table_creation/fake_to_hive_recreate_schema.conf",
                "/auto_table_creation/hive_auto_recreate_to_assert.conf");
    }

    @TestTemplate
    public void testAutoTableCreationORCFormat(TestContainer container) throws Exception {
        executeJob(
                container,
                "/auto_table_creation/fake_to_hive_custom_template.conf",
                "/auto_table_creation/hive_auto_orc_format_to_assert.conf");
    }

    @TestTemplate
    public void testExistingOrcTableCompression(TestContainer container) throws Exception {
        verifyExistingOrcTableCompression(container, "inherited", CompressionKind.SNAPPY);
        verifyExistingOrcTableCompression(container, "override", CompressionKind.NONE);
    }

    /**
     * Waits for the sink job to finish before inspecting published file codecs and exact Hive rows.
     * Drops the test table and removes copied files in finally, including after assertion failures.
     */
    private void verifyExistingOrcTableCompression(
            TestContainer container, String scenario, CompressionKind expectedCodec)
            throws Exception {
        String table = "test_orc_compression_" + scenario;
        String location = "/opt/hive/data/warehouse/" + table;
        try (Statement statement = hiveConnection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS default." + table);
            statement.execute(
                    "CREATE TABLE default."
                            + table
                            + " (pk_id BIGINT, name STRING, score INT) STORED AS ORC"
                            + " LOCATION '"
                            + location
                            + "'"
                            + " TBLPROPERTIES ('orc.compress'='SNAPPY')");
            try {
                Container.ExecResult result =
                        container.executeJob("/fake_to_hive_orc_" + scenario + ".conf");
                Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
                Container.ExecResult files =
                        hiveServerContainer.execInContainer(
                                "find", location, "-type", "f", "!", "-name", ".*", "!", "-name",
                                "_*");
                Assertions.assertEquals(0, files.getExitCode(), files.getStderr());
                Assertions.assertFalse(
                        files.getStdout().trim().isEmpty(), "No published ORC files");
                long rows = 0;
                for (String file : files.getStdout().trim().split("\\R")) {
                    java.nio.file.Path copy = Files.createTempFile("hive-orc-compression-", ".orc");
                    try {
                        hiveServerContainer.copyFileFromContainer(file, copy.toString());
                        try (Reader reader =
                                OrcFile.createReader(
                                        new Path(copy.toUri()),
                                        OrcFile.readerOptions(new Configuration()))) {
                            Assertions.assertEquals(
                                    expectedCodec, reader.getCompressionKind(), file);
                            rows += reader.getNumberOfRows();
                        }
                    } finally {
                        Files.deleteIfExists(copy);
                    }
                }
                Assertions.assertEquals(3, rows);
                try (ResultSet resultSet =
                        statement.executeQuery(
                                "SELECT pk_id, name, score FROM default."
                                        + table
                                        + " ORDER BY pk_id")) {
                    for (int id = 1; id <= 3; id++) {
                        Assertions.assertTrue(resultSet.next());
                        Assertions.assertEquals(id, resultSet.getLong(1));
                        Assertions.assertEquals(
                                String.valueOf((char) ('A' + id - 1)), resultSet.getString(2));
                        Assertions.assertEquals(100, resultSet.getInt(3));
                    }
                    Assertions.assertFalse(resultSet.next());
                }
            } finally {
                statement.execute("DROP TABLE IF EXISTS default." + table);
            }
        }
    }

    @TestTemplate
    public void testExistingParquetTableCompression(TestContainer container) throws Exception {
        verifyExistingParquetTableCompression(container, "inherited", CompressionCodecName.SNAPPY);
        verifyExistingParquetTableCompression(
                container, "override", CompressionCodecName.UNCOMPRESSED);
    }

    /**
     * Waits for the sink job to finish before inspecting published file codecs and exact Hive rows.
     * Drops the test table and removes copied files in finally, including after assertion failures.
     */
    private void verifyExistingParquetTableCompression(
            TestContainer container, String scenario, CompressionCodecName expectedCodec)
            throws Exception {
        String table = "test_parquet_compression_" + scenario;
        String location = "/opt/hive/data/warehouse/" + table;
        try (Statement statement = hiveConnection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS default." + table);
            statement.execute(
                    "CREATE TABLE default."
                            + table
                            + " (pk_id BIGINT, name STRING, score INT) STORED AS PARQUET"
                            + " LOCATION '"
                            + location
                            + "'"
                            + " TBLPROPERTIES ('parquet.compression'='SNAPPY')");
            try {
                Container.ExecResult result =
                        container.executeJob("/fake_to_hive_parquet_" + scenario + ".conf");
                Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
                Container.ExecResult files =
                        hiveServerContainer.execInContainer(
                                "find", location, "-type", "f", "!", "-name", ".*", "!", "-name",
                                "_*");
                Assertions.assertEquals(0, files.getExitCode(), files.getStderr());
                Assertions.assertFalse(
                        files.getStdout().trim().isEmpty(), "No published Parquet files");
                long rows = 0;
                for (String file : files.getStdout().trim().split("\\R")) {
                    java.nio.file.Path copy =
                            Files.createTempFile("hive-parquet-compression-", ".parquet");
                    try {
                        hiveServerContainer.copyFileFromContainer(file, copy.toString());
                        try (ParquetFileReader reader =
                                ParquetFileReader.open(
                                        HadoopInputFile.fromPath(
                                                new Path(copy.toUri()), new Configuration()))) {
                            Assertions.assertFalse(
                                    reader.getFooter().getBlocks().isEmpty(),
                                    "No Parquet row groups");
                            for (org.apache.parquet.hadoop.metadata.BlockMetaData rowGroup :
                                    reader.getFooter().getBlocks()) {
                                Assertions.assertFalse(rowGroup.getColumns().isEmpty());
                                for (org.apache.parquet.hadoop.metadata.ColumnChunkMetaData column :
                                        rowGroup.getColumns()) {
                                    Assertions.assertEquals(expectedCodec, column.getCodec(), file);
                                }
                                rows += rowGroup.getRowCount();
                            }
                        }
                    } finally {
                        Files.deleteIfExists(copy);
                    }
                }
                Assertions.assertEquals(3, rows);
                try (ResultSet resultSet =
                        statement.executeQuery(
                                "SELECT pk_id, name, score FROM default."
                                        + table
                                        + " ORDER BY pk_id")) {
                    for (int id = 1; id <= 3; id++) {
                        Assertions.assertTrue(resultSet.next());
                        Assertions.assertEquals(id, resultSet.getLong(1));
                        Assertions.assertEquals(
                                String.valueOf((char) ('A' + id - 1)), resultSet.getString(2));
                        Assertions.assertEquals(100, resultSet.getInt(3));
                    }
                    Assertions.assertFalse(resultSet.next());
                }
            } finally {
                statement.execute("DROP TABLE IF EXISTS default." + table);
            }
        }
    }

    @TestTemplate
    public void testAutoTableCreationDefaultTemplate(TestContainer container) throws Exception {
        executeJob(
                container,
                "/auto_table_creation/fake_to_hive_default_template.conf",
                "/auto_table_creation/hive_auto_create_default_to_assert.conf");
    }

    @TestTemplate
    public void testAutoTableCreationAllTypes(TestContainer container) throws Exception {
        // Run the all-types job
        Container.ExecResult execResult =
                container.executeJob("/auto_table_creation/fake_to_hive_all_types.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        // Verify column types via DESCRIBE (name, type)
        java.util.Map<String, String> expected = new java.util.LinkedHashMap<>();
        expected.put("c_string", "string");
        expected.put("c_boolean", "boolean");
        expected.put("c_tinyint", "tinyint");
        expected.put("c_smallint", "smallint");
        expected.put("c_int", "int");
        expected.put("c_bigint", "bigint");
        expected.put("c_float", "float");
        expected.put("c_double", "double");
        expected.put("c_decimal", "decimal(10,2)");
        expected.put("c_bytes", "binary");
        expected.put("c_date", "date");
        expected.put("c_timestamp", "timestamp");
        expected.put("c_array", "array<int>");
        expected.put("c_map", "map<string,int>");
        expected.put("c_row", "struct<f1:int,f2:string,f3:array<double>,f4:map<string,string>>");

        try (java.sql.Statement stmt = this.hiveConnection.createStatement();
                java.sql.ResultSet rs = stmt.executeQuery("DESCRIBE default.test_all_types")) {
            java.util.Map<String, String> actual = new java.util.LinkedHashMap<>();
            while (rs.next()) {
                String col = rs.getString(1);
                String typ = rs.getString(2);
                if (col == null || typ == null) {
                    continue;
                }
                col = col.trim();
                typ = typ.trim().toLowerCase().replaceAll("\\s+", "");
                if (expected.containsKey(col)) {
                    actual.put(col, typ);
                }
            }
            // normalize expected formatting
            java.util.Map<String, String> normalizedExpected = new java.util.LinkedHashMap<>();
            expected.forEach(
                    (k, v) -> normalizedExpected.put(k, v.toLowerCase().replaceAll("\\s+", "")));

            // Assert all expected columns present and types match (case/space insensitive)
            Assertions.assertEquals(normalizedExpected, actual);
        }
    }
}
