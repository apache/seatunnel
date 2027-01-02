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

package org.apache.seatunnel.e2e.connector.paimon;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.utils.DateTimeUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;

import lombok.extern.slf4j.Slf4j;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.awaitility.Awaitility.given;

@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK},
        disabledReason =
                "Spark and Flink engine can not auto create paimon table on worker node in local file(e.g flink tm) by savemode feature which can lead error")
@Slf4j
public class PaimonSinkCDCIT extends AbstractPaimonIT implements TestResource {

    /** Config used to verify the schema mismatch error after the target Paimon table exists. */
    private static final String ERROR_SCHEMA_CONF =
            "/fake_cdc_sink_paimon_case1_with_error_schema.conf";

    @BeforeEach
    @Override
    public void startUp() throws Exception {
        this.isWindows =
                System.getProperties().getProperty("os.name").toUpperCase().contains("WINDOWS");
    }

    @AfterEach
    @Override
    public void tearDown() throws Exception {}

    @TestTemplate
    public void testSinkWithMultipleInBatchMode(TestContainer container) throws Exception {
        Container.ExecResult execOneResult =
                container.executeJob("/fake_cdc_sink_paimon_case9.conf");
        Assertions.assertEquals(0, execOneResult.getExitCode());

        AtomicLong firstSnapshotId = new AtomicLong();
        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            FileStoreTable tableAfterFirstJob =
                                    (FileStoreTable) getTable("seatunnel_namespace9", TARGET_TABLE);
                            Assertions.assertEquals(
                                    "orc",
                                    tableAfterFirstJob
                                            .options()
                                            .get(CoreOptions.FILE_FORMAT.key()));
                            Long latestId = tableAfterFirstJob.snapshotManager().latestSnapshotId();
                            Assertions.assertNotNull(latestId);
                            List<String> firstSnapshotFormats =
                                    deltaFileFormats(tableAfterFirstJob, latestId);
                            Assertions.assertFalse(firstSnapshotFormats.isEmpty());
                            Assertions.assertTrue(
                                    firstSnapshotFormats.stream().allMatch("orc"::equalsIgnoreCase),
                                    "Expected orc files from table creation job, got: "
                                            + firstSnapshotFormats);
                            firstSnapshotId.set(latestId);
                        });

        Container.ExecResult execTwoResult =
                container.executeJob("/fake_cdc_sink_paimon_case10.conf");
        Assertions.assertEquals(0, execTwoResult.getExitCode());

        AtomicLong secondSnapshotId = new AtomicLong();
        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            FileStoreTable tableAfterSecondJob =
                                    (FileStoreTable) getTable("seatunnel_namespace9", TARGET_TABLE);
                            Assertions.assertEquals(
                                    "orc",
                                    tableAfterSecondJob
                                            .options()
                                            .get(CoreOptions.FILE_FORMAT.key()));
                            Long latestId =
                                    tableAfterSecondJob.snapshotManager().latestSnapshotId();
                            Assertions.assertNotNull(latestId);
                            Assertions.assertTrue(latestId > firstSnapshotId.get());
                            List<String> secondSnapshotFormats =
                                    deltaFileFormats(tableAfterSecondJob, latestId);
                            Assertions.assertFalse(secondSnapshotFormats.isEmpty());
                            Assertions.assertTrue(
                                    secondSnapshotFormats.stream()
                                            .allMatch("parquet"::equalsIgnoreCase),
                                    "Expected parquet files from dynamic write-props overlay, got: "
                                            + secondSnapshotFormats);
                            secondSnapshotId.set(latestId);
                        });

        // Planned reload: rerun the same dynamic write-props job against the existing table
        Container.ExecResult execThreeResult =
                container.executeJob("/fake_cdc_sink_paimon_case10.conf");
        Assertions.assertEquals(0, execThreeResult.getExitCode());

        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            FileStoreTable tableAfterReload =
                                    (FileStoreTable) getTable("seatunnel_namespace9", TARGET_TABLE);
                            Assertions.assertEquals(
                                    "orc",
                                    tableAfterReload.options().get(CoreOptions.FILE_FORMAT.key()));
                            Long thirdSnapshotId =
                                    tableAfterReload.snapshotManager().latestSnapshotId();
                            Assertions.assertNotNull(thirdSnapshotId);
                            Assertions.assertTrue(thirdSnapshotId > secondSnapshotId.get());
                            List<String> thirdSnapshotFormats =
                                    deltaFileFormats(tableAfterReload, thirdSnapshotId);
                            Assertions.assertFalse(thirdSnapshotFormats.isEmpty());
                            Assertions.assertTrue(
                                    thirdSnapshotFormats.stream()
                                            .allMatch("parquet"::equalsIgnoreCase),
                                    "Expected parquet files after reload, got: "
                                            + thirdSnapshotFormats);
                            List<PaimonRecord> paimonRecords =
                                    loadPaimonData("seatunnel_namespace9", TARGET_TABLE);
                            Assertions.assertEquals(3, paimonRecords.size());
                            paimonRecords.forEach(
                                    paimonRecord -> {
                                        if (paimonRecord.getPkId() == 1) {
                                            Assertions.assertEquals("A", paimonRecord.getName());
                                        }
                                        if (paimonRecord.getPkId() == 2
                                                || paimonRecord.getPkId() == 3) {
                                            Assertions.assertEquals("CCC", paimonRecord.getName());
                                        }
                                    });
                        });
    }

    private static List<String> deltaFileFormats(FileStoreTable table, long snapshotId) {
        return table.newSnapshotReader().withMode(ScanMode.DELTA).withSnapshot(snapshotId).read()
                .dataSplits().stream()
                .flatMap(split -> split.dataFiles().stream())
                .map(DataFileMeta::fileFormat)
                .collect(Collectors.toList());
    }

    @TestTemplate
    public void testFakeCDCSinkPaimon(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob("/fake_cdc_sink_paimon_case1.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            List<PaimonRecord> paimonRecords =
                                    loadPaimonData("seatunnel_namespace1", TARGET_TABLE);
                            Assertions.assertEquals(2, paimonRecords.size());
                            paimonRecords.forEach(
                                    paimonRecord -> {
                                        if (paimonRecord.getPkId() == 1) {
                                            Assertions.assertEquals("A_1", paimonRecord.getName());
                                        }
                                        if (paimonRecord.getPkId() == 3) {
                                            Assertions.assertEquals("C", paimonRecord.getName());
                                        }
                                    });
                        });
    }

    @TestTemplate
    public void testSinkWithIncompatibleSchema(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob("/fake_cdc_sink_paimon_case1.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Container.ExecResult errResult = container.executeJob(ERROR_SCHEMA_CONF);
        Assertions.assertEquals(1, errResult.getExitCode());
        Assertions.assertTrue(
                errResult
                        .getStderr()
                        .contains(
                                "['Paimon': The source field with schema 'name INT', expected field schema of sink is '`name` INT'; whose actual schema in the sink table is '`name` STRING'. Please check schema of sink table.]"));
    }

    @TestTemplate
    public void testFakeMultipleTableSinkPaimon(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob("/fake_cdc_sink_paimon_case2.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            // Check FakeDatabase1.FakeTable1
                            List<PaimonRecord> fake1PaimonRecords =
                                    loadPaimonData(FAKE_DATABASE1, FAKE_TABLE1);
                            Assertions.assertEquals(2, fake1PaimonRecords.size());
                            fake1PaimonRecords.forEach(
                                    paimonRecord -> {
                                        if (paimonRecord.getPkId() == 1) {
                                            Assertions.assertEquals("A_1", paimonRecord.getName());
                                        }
                                        if (paimonRecord.getPkId() == 3) {
                                            Assertions.assertEquals("C", paimonRecord.getName());
                                        }
                                    });
                            // Check FakeDatabase2.FakeTable1
                            List<PaimonRecord> fake2PaimonRecords =
                                    loadPaimonData(FAKE_DATABASE2, FAKE_TABLE2);
                            Assertions.assertEquals(2, fake2PaimonRecords.size());
                            fake2PaimonRecords.forEach(
                                    paimonRecord -> {
                                        if (paimonRecord.getPkId() == 100) {
                                            Assertions.assertEquals(
                                                    "A_100", paimonRecord.getName());
                                        }
                                        if (paimonRecord.getPkId() == 200) {
                                            Assertions.assertEquals("C", paimonRecord.getName());
                                        }
                                    });
                        });
    }

    @TestTemplate
    public void testFakeCDCSinkPaimonWithMultipleBucket(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob("/fake_cdc_sink_paimon_case3.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Table table = getTable("seatunnel_namespace3", TARGET_TABLE);
                            String bucket = table.options().get(CoreOptions.BUCKET.key());
                            Assertions.assertTrue(StringUtils.isNoneBlank(bucket));
                            Assertions.assertEquals(2, Integer.valueOf(bucket));
                            List<PaimonRecord> paimonRecords =
                                    loadPaimonData("seatunnel_namespace3", TARGET_TABLE);
                            Assertions.assertEquals(2, paimonRecords.size());
                            paimonRecords.forEach(
                                    paimonRecord -> {
                                        if (paimonRecord.getPkId() == 1) {
                                            Assertions.assertEquals("A_1", paimonRecord.getName());
                                        }
                                        if (paimonRecord.getPkId() == 3) {
                                            Assertions.assertEquals("C", paimonRecord.getName());
                                        }
                                    });
                        });
    }

    @TestTemplate
    public void testFakeCDCSinkPaimonWithPartition(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob("/fake_cdc_sink_paimon_case4.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Table table = getTable("seatunnel_namespace4", TARGET_TABLE);
                            List<String> partitionKeys = table.partitionKeys();
                            List<String> primaryKeys = table.primaryKeys();
                            Assertions.assertTrue(partitionKeys.contains("dt"));
                            Assertions.assertEquals(2, primaryKeys.size());
                            Assertions.assertTrue(primaryKeys.contains("pk_id"));
                            Assertions.assertTrue(primaryKeys.contains("dt"));
                            ReadBuilder readBuilder = table.newReadBuilder();
                            TableScan.Plan plan = readBuilder.newScan().plan();
                            TableRead tableRead = readBuilder.newRead();
                            List<PaimonRecord> result = new ArrayList<>();
                            try (RecordReader<InternalRow> reader = tableRead.createReader(plan)) {
                                reader.forEachRemaining(
                                        row -> {
                                            result.add(
                                                    new PaimonRecord(
                                                            row.getLong(0),
                                                            row.getString(1).toString(),
                                                            row.getString(2).toString()));
                                            log.info(
                                                    "key_id:"
                                                            + row.getLong(0)
                                                            + ", name:"
                                                            + row.getString(1)
                                                            + ", dt:"
                                                            + row.getString(2));
                                        });
                            }
                            Assertions.assertEquals(2, result.size());
                            List<PaimonRecord> filterRecords =
                                    result.stream()
                                            .filter(record -> record.pkId == 1)
                                            .collect(Collectors.toList());
                            Assertions.assertEquals(1, filterRecords.size());
                            PaimonRecord paimonRecord = filterRecords.get(0);
                            Assertions.assertEquals("A_1", paimonRecord.getName());
                            Assertions.assertEquals("2024-03-20", paimonRecord.getDt());
                        });
    }

    @TestTemplate
    public void testFakeCDCSinkPaimonWithParquet(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob("/fake_cdc_sink_paimon_case5.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Table table = getTable("seatunnel_namespace5", TARGET_TABLE);
                            String fileFormat = table.options().get(CoreOptions.FILE_FORMAT.key());
                            Assertions.assertTrue(StringUtils.isNoneBlank(fileFormat));
                            Assertions.assertEquals("parquet", fileFormat);
                            List<PaimonRecord> paimonRecords =
                                    loadPaimonData("seatunnel_namespace5", TARGET_TABLE);
                            Assertions.assertEquals(2, paimonRecords.size());
                            paimonRecords.forEach(
                                    paimonRecord -> {
                                        if (paimonRecord.getPkId() == 1) {
                                            Assertions.assertEquals("A_1", paimonRecord.getName());
                                        }
                                        if (paimonRecord.getPkId() == 3) {
                                            Assertions.assertEquals("C", paimonRecord.getName());
                                        }
                                    });
                        });
    }

    @TestTemplate
    public void testFakeCDCSinkPaimonWithAvro(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob("/fake_cdc_sink_paimon_case6.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Table table = getTable("seatunnel_namespace6", TARGET_TABLE);
                            String fileFormat = table.options().get(CoreOptions.FILE_FORMAT.key());
                            Assertions.assertTrue(StringUtils.isNoneBlank(fileFormat));
                            Assertions.assertEquals("avro", fileFormat);
                            List<PaimonRecord> paimonRecords =
                                    loadPaimonData("seatunnel_namespace6", TARGET_TABLE);
                            Assertions.assertEquals(2, paimonRecords.size());
                            paimonRecords.forEach(
                                    paimonRecord -> {
                                        if (paimonRecord.getPkId() == 1) {
                                            Assertions.assertEquals("A_1", paimonRecord.getName());
                                        }
                                        if (paimonRecord.getPkId() == 3) {
                                            Assertions.assertEquals("C", paimonRecord.getName());
                                        }
                                    });
                        });
    }

    @TestTemplate
    public void testFakeCDCSinkPaimonWithTimestampNAndRead(TestContainer container)
            throws Exception {
        Container.ExecResult execResult = container.executeJob("/fake_cdc_sink_paimon_case7.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            FileStoreTable table =
                                    (FileStoreTable) getTable("seatunnel_namespace7", TARGET_TABLE);
                            List<DataField> fields = table.schema().fields();
                            for (DataField field : fields) {
                                if (field.name().equalsIgnoreCase("one_time")) {
                                    Assertions.assertEquals(
                                            0, ((TimestampType) field.type()).getPrecision());
                                }
                                if (field.name().equalsIgnoreCase("two_time")) {
                                    Assertions.assertEquals(
                                            3, ((TimestampType) field.type()).getPrecision());
                                }
                                if (field.name().equalsIgnoreCase("three_time")) {
                                    Assertions.assertEquals(
                                            6, ((TimestampType) field.type()).getPrecision());
                                }
                                if (field.name().equalsIgnoreCase("four_time")) {
                                    Assertions.assertEquals(
                                            9, ((TimestampType) field.type()).getPrecision());
                                }
                            }
                            ReadBuilder readBuilder = table.newReadBuilder();
                            TableScan.Plan plan = readBuilder.newScan().plan();
                            TableRead tableRead = readBuilder.newRead();
                            List<PaimonRecord> result = new ArrayList<>();
                            try (RecordReader<InternalRow> reader = tableRead.createReader(plan)) {
                                reader.forEachRemaining(
                                        row ->
                                                result.add(
                                                        new PaimonRecord(
                                                                row.getLong(0),
                                                                row.getString(1).toString(),
                                                                row.getTimestamp(2, 0),
                                                                row.getTimestamp(3, 3),
                                                                row.getTimestamp(4, 6),
                                                                row.getTimestamp(5, 9))));
                            }
                            Assertions.assertEquals(2, result.size());
                            for (PaimonRecord paimonRecord : result) {
                                Assertions.assertEquals(
                                        "2024-03-10T10:00:12", paimonRecord.oneTime.toString());
                                Assertions.assertEquals(
                                        "2024-03-10T10:00:00.123", paimonRecord.twoTime.toString());
                                Assertions.assertEquals(
                                        "2024-03-10T10:00:00.123456",
                                        paimonRecord.threeTime.toString());
                                Assertions.assertEquals(
                                        "2024-03-10T10:00:00.123456789",
                                        paimonRecord.fourTime.toString());
                            }
                        });

        Container.ExecResult readResult =
                container.executeJob("/paimon_to_assert_with_timestampN.conf");
        Assertions.assertEquals(0, readResult.getExitCode());
    }

    @TestTemplate
    public void testFakeSinkPaimonWithDate(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob("/fake_cdc_sink_paimon_case8.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            FileStoreTable table =
                                    (FileStoreTable) getTable("seatunnel_namespace8", TARGET_TABLE);
                            List<DataField> fields = table.schema().fields();
                            for (DataField field : fields) {
                                if (field.name().equalsIgnoreCase("one_date")) {
                                    Assertions.assertTrue(field.type() instanceof DateType);
                                }
                            }
                            ReadBuilder readBuilder = table.newReadBuilder();
                            TableScan.Plan plan = readBuilder.newScan().plan();
                            TableRead tableRead = readBuilder.newRead();
                            List<PaimonRecord> result = new ArrayList<>();
                            try (RecordReader<InternalRow> reader = tableRead.createReader(plan)) {
                                reader.forEachRemaining(
                                        row ->
                                                result.add(
                                                        new PaimonRecord(
                                                                row.getLong(0),
                                                                row.getString(1).toString(),
                                                                row.getInt(2))));
                            }
                            Assertions.assertEquals(3, result.size());
                            for (PaimonRecord paimonRecord : result) {
                                if (paimonRecord.getPkId() == 1) {
                                    Assertions.assertEquals(
                                            paimonRecord.oneDate,
                                            DateTimeUtils.toInternal(
                                                    LocalDate.parse("2024-03-20")));
                                } else {
                                    Assertions.assertEquals(
                                            paimonRecord.oneDate,
                                            DateTimeUtils.toInternal(
                                                    LocalDate.parse("2024-03-10")));
                                }
                            }
                        });
    }

    @TestTemplate
    public void testFakeSinkPaimonWithFullTypeAndReadWithFilter(TestContainer container)
            throws Exception {
        Container.ExecResult writeResult =
                container.executeJob("/fake_to_paimon_with_full_type.conf");
        Assertions.assertEquals(0, writeResult.getExitCode());
        Container.ExecResult readResult =
                container.executeJob("/paimon_to_assert_with_filter1.conf");
        Assertions.assertEquals(0, readResult.getExitCode());
        Container.ExecResult readResult2 =
                container.executeJob("/paimon_to_assert_with_filter2.conf");
        Assertions.assertEquals(0, readResult2.getExitCode());
        Container.ExecResult readNotSelectedResult =
                container.executeJob("/paimon_filter_on_not_selected_column.conf");
        Assertions.assertEquals(
                0, readNotSelectedResult.getExitCode(), readNotSelectedResult.getStderr());
        Container.ExecResult readResult3 =
                container.executeJob("/paimon_to_assert_with_filter3.conf");
        Assertions.assertEquals(0, readResult3.getExitCode());
        Container.ExecResult readResult4 =
                container.executeJob("/paimon_to_assert_with_filter4.conf");
        Assertions.assertEquals(0, readResult4.getExitCode());
        Container.ExecResult readResult5 =
                container.executeJob("/paimon_to_assert_with_filter5.conf");
        Assertions.assertEquals(0, readResult5.getExitCode());
        Container.ExecResult readResult6 =
                container.executeJob("/paimon_to_assert_with_filter6.conf");
        Assertions.assertEquals(0, readResult6.getExitCode());
        Container.ExecResult readResult7 =
                container.executeJob("/paimon_to_assert_with_filter7.conf");
        Assertions.assertEquals(0, readResult7.getExitCode());
        Container.ExecResult readResult8 =
                container.executeJob("/paimon_to_assert_with_filter8.conf");
        Assertions.assertEquals(0, readResult8.getExitCode());
        Container.ExecResult readResult9 =
                container.executeJob("/paimon_to_assert_with_filter9.conf");
        Assertions.assertEquals(0, readResult9.getExitCode());
        Container.ExecResult readResult10 =
                container.executeJob("/paimon_to_assert_with_filter10.conf");
        Assertions.assertEquals(0, readResult10.getExitCode());
    }

    @TestTemplate
    public void testSinkPaimonTruncateTable(TestContainer container) throws Exception {
        Container.ExecResult writeResult =
                container.executeJob("/fake_sink_paimon_truncate_with_local_case1.conf");
        Assertions.assertEquals(0, writeResult.getExitCode());

        // The container writes the table directory as root, while this test creates tag/branch
        // metadata from the host runner user. Relax permissions on the bind-mounted database dir
        // so Linux CI runners can write tag/ and branch/ subdirectories before DROP_DATA runs.
        container.executeExtraCommands(
                runtime -> {
                    Container.ExecResult chmodResult =
                            runtime.execInContainer(
                                    "chmod",
                                    "-R",
                                    "a+rwX",
                                    "/tmp/seatunnel_mnt/"
                                            + NAMESPACE
                                            + "/seatunnel_namespace10.db");
                    Assertions.assertEquals(0, chmodResult.getExitCode(), chmodResult.getStderr());
                });

        AtomicLong schemaIdBeforeTruncate = new AtomicLong();
        AtomicLong snapshotIdBeforeTruncate = new AtomicLong();
        String retainedTag = "before_drop_data";
        String retainedBranch = "history_branch";
        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            FileStoreTable tableBeforeTruncate =
                                    (FileStoreTable)
                                            getTable("seatunnel_namespace10", TARGET_TABLE);
                            Long latestSnapshotId =
                                    tableBeforeTruncate.snapshotManager().latestSnapshotId();
                            Assertions.assertNotNull(latestSnapshotId);
                            schemaIdBeforeTruncate.set(tableBeforeTruncate.schema().id());
                            snapshotIdBeforeTruncate.set(latestSnapshotId);
                            if (!tableBeforeTruncate.tagManager().tagExists(retainedTag)) {
                                tableBeforeTruncate.createTag(retainedTag, latestSnapshotId);
                            }
                            if (!tableBeforeTruncate.branchManager().branchExists(retainedBranch)) {
                                tableBeforeTruncate.createBranch(retainedBranch);
                            }
                        });

        Container.ExecResult readResult =
                container.executeJob("/fake_sink_paimon_truncate_with_local_case2.conf");
        Assertions.assertEquals(0, readResult.getExitCode());
        given().ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(30L, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            FileStoreTable tableAfterTruncate =
                                    (FileStoreTable)
                                            getTable("seatunnel_namespace10", TARGET_TABLE);
                            Assertions.assertEquals(
                                    schemaIdBeforeTruncate.get(), tableAfterTruncate.schema().id());
                            Assertions.assertTrue(
                                    tableAfterTruncate.tagManager().tagExists(retainedTag));
                            Assertions.assertTrue(
                                    tableAfterTruncate
                                            .branchManager()
                                            .branchExists(retainedBranch));
                            Assertions.assertNotNull(
                                    tableAfterTruncate
                                            .snapshotManager()
                                            .snapshot(snapshotIdBeforeTruncate.get()));
                            Long latestSnapshotId =
                                    tableAfterTruncate.snapshotManager().latestSnapshotId();
                            Assertions.assertNotNull(latestSnapshotId);
                            boolean hasOverwriteCommit = false;
                            for (long id = snapshotIdBeforeTruncate.get() + 1;
                                    id <= latestSnapshotId;
                                    id++) {
                                if (tableAfterTruncate.snapshotManager().snapshot(id).commitKind()
                                        == Snapshot.CommitKind.OVERWRITE) {
                                    hasOverwriteCommit = true;
                                    break;
                                }
                            }
                            Assertions.assertTrue(
                                    hasOverwriteCommit,
                                    "Expected an OVERWRITE snapshot committed by DROP_DATA");

                            List<PaimonRecord> paimonRecords =
                                    loadPaimonData("seatunnel_namespace10", TARGET_TABLE);
                            Assertions.assertEquals(2, paimonRecords.size());
                            paimonRecords.forEach(
                                    paimonRecord -> {
                                        if (paimonRecord.getPkId() == 1) {
                                            Assertions.assertEquals("Aa", paimonRecord.getName());
                                        }
                                        if (paimonRecord.getPkId() == 2) {
                                            Assertions.assertEquals("Bb", paimonRecord.getName());
                                        }
                                        Assertions.assertEquals(200, paimonRecord.getScore());
                                    });
                            List<Long> ids =
                                    paimonRecords.stream()
                                            .map(PaimonRecord::getPkId)
                                            .collect(Collectors.toList());
                            Assertions.assertFalse(ids.contains(3L));
                        });
    }

    @TestTemplate
    public void testChangelogLookup(TestContainer container) throws Exception {
        // create Paimon table (changelog-producer=lookup)
        Container.ExecResult writeResult =
                container.executeJob("/changelog_fake_cdc_sink_paimon_case1_ddl.conf");
        Assertions.assertEquals(0, writeResult.getExitCode());
        String[] jobIds =
                new String[] {
                    String.valueOf(JobIdGenerator.newJobId()),
                    String.valueOf(JobIdGenerator.newJobId()),
                    String.valueOf(JobIdGenerator.newJobId())
                };
        log.info("jobIds: {}", Arrays.toString(jobIds));
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        // read changelog and write to append only paimon table
        futures.add(
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                container.executeJob("/changelog_paimon_to_paimon.conf", jobIds[0]);
                            } catch (Exception e) {
                                throw new SeaTunnelException(e);
                            }
                        }));
        TimeUnit.SECONDS.sleep(10);
        // dml: insert data
        futures.add(
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                container.executeJob(
                                        "/changelog_fake_cdc_sink_paimon_case1_insert_data.conf",
                                        jobIds[1]);
                            } catch (Exception e) {
                                throw new SeaTunnelException(e);
                            }
                        }));
        // dml: update and delete data
        TimeUnit.SECONDS.sleep(10);
        futures.add(
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                container.executeJob(
                                        "/changelog_fake_cdc_sink_paimon_case1_update_data.conf",
                                        jobIds[2]);
                            } catch (Exception e) {
                                throw new SeaTunnelException(e);
                            }
                        }));
        // stream job running 60 seconds
        TimeUnit.SECONDS.sleep(60);
        // cancel stream job
        container.cancelJob(jobIds[1]);
        container.cancelJob(jobIds[2]);
        container.cancelJob(jobIds[0]);
        changeLogEnabled = true;
        List<PaimonRecord> paimonRecords1 = loadPaimonData("seatunnel_namespace", "st_test_sink");
        List<String> actual1 =
                paimonRecords1.stream()
                        .map(PaimonRecord::toChangeLogLookUp)
                        .collect(Collectors.toList());
        log.info("paimon records: {}", actual1);
        Assertions.assertEquals(8, actual1.size());
        Assertions.assertEquals(
                Arrays.asList(
                        "[+I, 1, A, 100, +I]",
                        "[+I, 2, B, 100, +I]",
                        "[+I, 3, C, 100, +I]",
                        "[+I, 1, A, 100, -U]",
                        "[+I, 1, Aa, 200, +U]",
                        "[+I, 2, B, 100, -U]",
                        "[+I, 2, Bb, 90, +U]",
                        "[+I, 3, C, 100, -D]"),
                actual1);
        List<PaimonRecord> paimonRecords2 = loadPaimonData("seatunnel_namespace", "st_test_lookup");
        List<String> actual2 =
                paimonRecords2.stream()
                        .map(PaimonRecord::toChangeLogFull)
                        .collect(Collectors.toList());
        log.info("paimon records: {}", actual2);
        Assertions.assertEquals(2, actual2.size());
        Assertions.assertEquals(Arrays.asList("[+U, 1, Aa, 200]", "[+I, 2, Bb, 90]"), actual2);
        changeLogEnabled = false;
        futures.forEach(future -> future.cancel(true));
    }

    @TestTemplate
    public void testChangelogFullCompaction(TestContainer container) throws Exception {
        Long jobId = JobIdGenerator.newJobId();
        log.info("jobId: {}", jobId);
        CompletableFuture<Void> voidCompletableFuture =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                container.executeJob(
                                        "/changelog_fake_cdc_sink_paimon_case2.conf",
                                        String.valueOf(jobId));
                            } catch (Exception e) {
                                throw new SeaTunnelException(e);
                            }
                        });
        // stream job running 20 seconds
        TimeUnit.SECONDS.sleep(20);
        changeLogEnabled = true;
        // cancel stream job
        container.cancelJob(String.valueOf(jobId));
        TimeUnit.SECONDS.sleep(5);
        List<PaimonRecord> paimonRecords = loadPaimonData("seatunnel_namespace", "st_test_full");
        List<String> actual =
                paimonRecords.stream()
                        .map(PaimonRecord::toChangeLogFull)
                        .collect(Collectors.toList());
        log.info("paimon records: {}", actual);
        Assertions.assertEquals(2, actual.size());
        Assertions.assertEquals(Arrays.asList("[+U, 1, Aa, 200]", "[+I, 2, Bb, 90]"), actual);
        changeLogEnabled = false;
        voidCompletableFuture.cancel(true);
    }

    protected List<PaimonRecord> loadPaimonData(String dbName, String tbName) throws Exception {
        FileStoreTable table = (FileStoreTable) getTable(dbName, tbName);
        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().plan();
        TableRead tableRead = readBuilder.newRead();
        List<PaimonRecord> result = new ArrayList<>();
        log.info(
                "====================================Paimon data===========================================");
        log.info(
                "==========================================================================================");
        log.info(
                "==========================================================================================");
        try (RecordReader<InternalRow> reader = tableRead.createReader(plan)) {
            reader.forEachRemaining(
                    row -> {
                        PaimonRecord paimonRecord;
                        if (changeLogEnabled) {
                            paimonRecord =
                                    new PaimonRecord(
                                            row.getRowKind(),
                                            row.getLong(0),
                                            row.getString(1).toString());
                        } else {
                            paimonRecord =
                                    new PaimonRecord(row.getLong(0), row.getString(1).toString());
                        }
                        if (table.schema().fieldNames().contains("score")) {
                            paimonRecord.setScore(row.getInt(2));
                        }
                        if (table.schema().fieldNames().contains("op")) {
                            paimonRecord.setOp(row.getString(3).toString());
                        }
                        result.add(paimonRecord);
                        log.info(
                                "rowKind:"
                                        + row.getRowKind().shortString()
                                        + ", key_id:"
                                        + row.getLong(0)
                                        + ", name:"
                                        + row.getString(1));
                    });
        }
        log.info(
                "==========================================================================================");
        log.info(
                "==========================================================================================");
        log.info(
                "==========================================================================================");
        return result;
    }
}
