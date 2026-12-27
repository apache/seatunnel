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

package org.apache.seatunnel.e2e.connector.hudi;

import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.container.TestContainerId;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;

import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.e2e.common.container.AbstractTestContainer.HOST_VOLUME_MOUNT_PATH;
import static org.awaitility.Awaitility.given;

/**
 * Verifies committed local Hudi output through the existing eligible engine containers. Append-key
 * checks inspect persisted record metadata rather than inferring success from the job exit alone.
 */
@DisabledOnContainer(
        value = {TestContainerId.SPARK_2_4},
        type = {},
        disabledReason = "")
@Slf4j
public class HudiIT extends TestSuiteBase {

    private static final String DATABASE = "st";
    private static final String DEFAULT_DATABASE = "default";
    private static final String TABLE_NAME = "st_test";
    private static final String EXACTLY_ONCE_TABLE_NAME = "st_test_exactly_once";
    private static final String BULK_INSERT_TABLE_NAME = "bulk_insert_without_key";
    private static final String TABLE_PATH = HOST_VOLUME_MOUNT_PATH + "/hudi/";
    private static final String HOODIE_RECORD_KEY_FIELD = "_hoodie_record_key";

    @TestTemplate
    @DisabledOnContainer(
            value = {TestContainerId.SPARK_2_4},
            type = {EngineType.FLINK},
            disabledReason = "FLINK does not support the local Hudi catalog.")
    public void testRejectKerberosCredentialsWithoutSecurityConfiguration(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob("/hudi/fake_to_hudi_invalid_kerberos.conf");
        String output = result.getStdout() + result.getStderr();
        Assertions.assertNotEquals(0, result.getExitCode(), output);
        Assertions.assertTrue(output.contains("hadoop.security.authentication=kerberos"), output);
        Assertions.assertFalse(
                Files.exists(
                        Paths.get(
                                HOST_VOLUME_MOUNT_PATH,
                                "hudi_kerberos_negative",
                                "default",
                                "kerberos_negative",
                                ".hoodie")),
                "Rejected authentication must not leave a Hudi table or commit timeline");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {TestContainerId.SPARK_2_4},
            type = {EngineType.FLINK},
            disabledReason = "FLINK do not support local file catalog in hudi.")
    public void testWriteHudi(TestContainer container)
            throws IOException, InterruptedException, URISyntaxException {
        Container.ExecResult textWriteResult = container.executeJob("/hudi/fake_to_hudi.conf");
        Assertions.assertEquals(0, textWriteResult.getExitCode());
        Configuration configuration = new Configuration();
        configuration.set("fs.defaultFS", LocalFileSystem.DEFAULT_FS);
        Path inputPath =
                new Path(TABLE_PATH + File.separator + DATABASE + File.separator + TABLE_NAME);

        given().ignoreExceptions()
                .await()
                .atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            // read hudi data and count rows
                            ParquetReader<Group> reader =
                                    ParquetReader.builder(new GroupReadSupport(), inputPath)
                                            .withConf(configuration)
                                            .build();

                            long rowCount = 0;

                            // Read data and count rows
                            while (reader.read() != null) {
                                rowCount++;
                            }
                            Assertions.assertEquals(5, rowCount);
                        });
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {TestContainerId.SPARK_2_4},
            type = {EngineType.FLINK},
            disabledReason = "FLINK do not support local file catalog in hudi.")
    public void testWriteHudiWithOmitConfigItem(TestContainer container)
            throws IOException, InterruptedException, URISyntaxException {
        Container.ExecResult textWriteResult =
                container.executeJob("/hudi/fake_to_hudi_with_omit_config_item.conf");
        Assertions.assertEquals(0, textWriteResult.getExitCode());
        Configuration configuration = new Configuration();
        configuration.set("fs.defaultFS", LocalFileSystem.DEFAULT_FS);
        Path inputPath =
                new Path(
                        TABLE_PATH
                                + File.separator
                                + DEFAULT_DATABASE
                                + File.separator
                                + TABLE_NAME);

        given().ignoreExceptions()
                .await()
                .atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            // read hudi data and count rows
                            ParquetReader<Group> reader =
                                    ParquetReader.builder(new GroupReadSupport(), inputPath)
                                            .withConf(configuration)
                                            .build();

                            long rowCount = 0;

                            // Read data and count rows
                            while (reader.read() != null) {
                                rowCount++;
                            }
                            Assertions.assertEquals(5, rowCount);
                        });
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {TestContainerId.SPARK_2_4},
            type = {EngineType.FLINK},
            disabledReason = "FLINK do not support local file catalog in hudi.")
    public void testWriteHudiWithExactlyOnceSemantics(TestContainer container)
            throws IOException, InterruptedException, URISyntaxException {
        Container.ExecResult textWriteResult =
                container.executeJob("/hudi/fake_to_hudi_exactly_once.conf");
        Assertions.assertEquals(0, textWriteResult.getExitCode());
        Configuration configuration = new Configuration();
        configuration.set("fs.defaultFS", LocalFileSystem.DEFAULT_FS);
        // the records are committed when the checkpoint completes, so they are only visible after
        // the job finished
        Path inputPath =
                new Path(
                        TABLE_PATH
                                + File.separator
                                + DATABASE
                                + File.separator
                                + EXACTLY_ONCE_TABLE_NAME);

        given().ignoreExceptions()
                .await()
                .atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            ParquetReader<Group> reader =
                                    ParquetReader.builder(new GroupReadSupport(), inputPath)
                                            .withConf(configuration)
                                            .build();

                            long rowCount = 0;

                            while (reader.read() != null) {
                                rowCount++;
                            }
                            Assertions.assertEquals(5, rowCount);
                        });
    }

    /**
     * The packaged factory path has to accept a partitioned INSERT without {@code
     * record_key_fields}: the record key is generated while the partition path comes from the
     * configured field. A writer that only handled the converter would fail before committing the
     * expected partition.
     */
    @TestTemplate
    @DisabledOnContainer(
            value = {TestContainerId.SPARK_2_4},
            type = {EngineType.FLINK},
            disabledReason = "FLINK do not support local file catalog in hudi.")
    public void testWriteHudiWithOmitConfigItemAndPartition(TestContainer container)
            throws IOException, InterruptedException, URISyntaxException {
        Container.ExecResult result =
                container.executeJob("/hudi/fake_to_hudi_partitioned_omit_key.conf");
        Assertions.assertEquals(0, result.getExitCode());
        Configuration configuration = new Configuration();
        configuration.set("fs.defaultFS", LocalFileSystem.DEFAULT_FS);
        Path tablePath =
                new Path(
                        TABLE_PATH
                                + File.separator
                                + DEFAULT_DATABASE
                                + File.separator
                                + "st_partitioned_omit_key");
        Path partitionPath = new Path(tablePath, "dt=2026-12-02");

        given().ignoreExceptions()
                .await()
                .atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            FileSystem fileSystem = tablePath.getFileSystem(configuration);
                            Assertions.assertTrue(
                                    fileSystem.exists(new Path(tablePath, ".hoodie")),
                                    "the omitted-key INSERT must create a Hudi table");
                            Assertions.assertTrue(
                                    fileSystem.exists(partitionPath),
                                    "the omitted-key INSERT must commit into the partition derived"
                                            + " from dt, but "
                                            + partitionPath
                                            + " is missing");
                            long rowCount = 0;
                            for (FileStatus file : fileSystem.listStatus(partitionPath)) {
                                if (!file.getPath().getName().endsWith(".parquet")) {
                                    continue;
                                }
                                try (ParquetReader<Group> reader =
                                        ParquetReader.builder(
                                                        new GroupReadSupport(), file.getPath())
                                                .withConf(configuration)
                                                .build()) {
                                    while (reader.read() != null) {
                                        rowCount++;
                                    }
                                }
                            }
                            Assertions.assertEquals(
                                    2, rowCount, "the committed partition must hold both rows");
                        });
    }

    /**
     * Requires all three keyless BULK_INSERT rows to reach persisted Parquet with distinct
     * generated identities, detecting both the original null-key failure and accidental key reuse.
     */
    @TestTemplate
    @DisabledOnContainer(
            value = {TestContainerId.SPARK_2_4},
            type = {EngineType.FLINK},
            disabledReason = "FLINK do not support local file catalog in hudi.")
    public void testBulkInsertWithoutRecordKey(TestContainer container)
            throws IOException, InterruptedException, URISyntaxException {
        Container.ExecResult writeResult =
                container.executeJob("/hudi/fake_to_hudi_bulk_insert_without_key.conf");
        Assertions.assertEquals(0, writeResult.getExitCode(), writeResult.getStderr());
        Configuration configuration = new Configuration();
        configuration.set("fs.defaultFS", LocalFileSystem.DEFAULT_FS);
        Path tablePath =
                new Path(
                        TABLE_PATH
                                + File.separator
                                + DEFAULT_DATABASE
                                + File.separator
                                + BULK_INSERT_TABLE_NAME);

        given().ignoreExceptions()
                .await()
                .atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            try (ParquetReader<Group> reader =
                                    ParquetReader.builder(new GroupReadSupport(), tablePath)
                                            .withConf(configuration)
                                            .build()) {
                                Group firstRow = reader.read();
                                Assertions.assertNotNull(firstRow);
                                int recordKeyField =
                                        firstRow.getType().getFieldIndex(HOODIE_RECORD_KEY_FIELD);
                                Set<String> recordKeys = new HashSet<>();
                                for (Group row = firstRow; row != null; row = reader.read()) {
                                    String recordKey = row.getValueToString(recordKeyField, 0);
                                    Assertions.assertEquals(36, recordKey.length());
                                    Assertions.assertTrue(
                                            recordKeys.add(recordKey),
                                            "Duplicate generated record key");
                                }
                                Assertions.assertEquals(3, recordKeys.size());
                            }
                        });
    }
}
