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

package org.apache.seatunnel.connectors.seatunnel.iceberg.source.enumerator.scan;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.connectors.seatunnel.iceberg.IcebergCatalogLoader;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergCommonOptions;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSourceOptions;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopInputFile;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.types.Types;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Verifies the snapshot-locating options against a local hadoop-catalog table whose rows are
 * committed batch by batch: every batch produces exactly one append snapshot, so the planned
 * data-file sets identify the scanned snapshot range deterministically.
 */
@DisabledOnOs(OS.WINDOWS)
public class IcebergScanSplitPlannerTest {

    private static final String TABLE_NAME = "snapshot_planner_test";
    private static final TableIdentifier TABLE =
            TableIdentifier.of(Namespace.of("default"), TABLE_NAME);
    private static final Schema SCHEMA =
            new Schema(
                    Types.NestedField.optional(1, "f1", Types.LongType.get()),
                    Types.NestedField.optional(2, "f2", Types.StringType.get()));

    private static final int BATCH_SIZE = 3;
    private static final int BATCH_COUNT = 4;

    @TempDir static Path warehouseDir;

    private static Catalog CATALOG;
    private static Table TABLE_OBJECT;
    private static List<Long> SNAPSHOT_IDS;
    private static String WAREHOUSE_URI;

    @BeforeAll
    public static void startUp() throws IOException, InterruptedException {
        WAREHOUSE_URI = warehouseDir.toUri().toString();
        CATALOG =
                new IcebergCatalogLoader(
                                new IcebergSourceConfig(ReadonlyConfig.fromMap(configs(null))))
                        .loadCatalog();
        CATALOG.createTable(TABLE, SCHEMA);
        TABLE_OBJECT = CATALOG.loadTable(TABLE);

        GenericRecord record = GenericRecord.create(SCHEMA);
        record.setField("f1", Long.valueOf(0));
        record.setField("f2", "batch");
        GenericAppenderFactory appenderFactory = new GenericAppenderFactory(SCHEMA);
        SNAPSHOT_IDS = new ArrayList<>();
        for (int batch = 0; batch < BATCH_COUNT; batch++) {
            if (batch > 0) {
                // Iceberg stamps a snapshot with the commit wall clock. Wait for the clock to
                // move past the previous stamp so every snapshot gets a distinct millisecond and
                // the as-of-time lookup below cannot select a later snapshot instead.
                awaitSnapshotClockTick(TABLE_OBJECT.currentSnapshot().timestampMillis());
            }
            List<Record> records = new ArrayList<>();
            for (int i = 0; i < BATCH_SIZE; i++) {
                records.add(record.copy("f1", Long.valueOf(batch * BATCH_SIZE + i)));
            }
            Path externalFilePath =
                    warehouseDir.resolve(String.format("datafile_batch_%s.avro", batch));
            FileAppender<Record> fileAppender =
                    appenderFactory.newAppender(
                            Files.localOutput(externalFilePath.toFile()), FileFormat.AVRO);
            try (FileAppender<Record> closeable = fileAppender) {
                closeable.addAll(records);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
            DataFile dataFile =
                    DataFiles.builder(PartitionSpec.unpartitioned())
                            .withInputFile(
                                    HadoopInputFile.fromLocation(
                                            externalFilePath.toUri().toString(),
                                            new Configuration()))
                            .withMetrics(fileAppender.metrics())
                            .build();
            TABLE_OBJECT.newAppend().appendFile(dataFile).commit();
            SNAPSHOT_IDS.add(TABLE_OBJECT.currentSnapshot().snapshotId());
        }
        Assertions.assertEquals(BATCH_COUNT, SNAPSHOT_IDS.size());
        assertStrictlyIncreasingSnapshotTimestamps();
    }

    /** Waits until the wall clock is past {@code previousTimestamp}; fails after ten seconds. */
    private static void awaitSnapshotClockTick(long previousTimestamp) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000L;
        while (System.currentTimeMillis() <= previousTimestamp) {
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException(
                        "the system clock did not advance past the previous snapshot timestamp "
                                + previousTimestamp);
            }
            Thread.sleep(1L);
        }
    }

    /**
     * The timestamp test selects one snapshot by its commit stamp, so the fixture must guarantee
     * that every snapshot carries a distinct one.
     */
    private static void assertStrictlyIncreasingSnapshotTimestamps() {
        List<Long> timestamps = new ArrayList<>();
        for (Long snapshotId : SNAPSHOT_IDS) {
            timestamps.add(TABLE_OBJECT.snapshot(snapshotId).timestampMillis());
        }
        for (int i = 1; i < timestamps.size(); i++) {
            long previous = timestamps.get(i - 1);
            long current = timestamps.get(i);
            Assertions.assertTrue(
                    current > previous,
                    () ->
                            "expected distinct snapshot timestamps, got "
                                    + previous
                                    + " then "
                                    + current);
        }
    }

    @AfterAll
    public static void tearDown() {
        if (CATALOG != null) {
            CATALOG.dropTable(TABLE);
        }
    }

    @Test
    public void testUseSnapshotIdTimeTravelReadsCumulativeFiles() {
        IcebergScanContext context =
                scanContext(IcebergSourceOptions.KEY_USE_SNAPSHOT_ID.key(), SNAPSHOT_IDS.get(0));
        Assertions.assertEquals(expectedFiles(0, 1), plannedFileNames(context));
    }

    @Test
    public void testUseSnapshotTimestampTimeTravelsToSameSnapshot() {
        // The seed guarantees a distinct commit stamp per snapshot, so this as-of-time lookup lands
        // on exactly the second snapshot instead of a later one sharing the same millisecond.
        long timestamp = TABLE_OBJECT.snapshot(SNAPSHOT_IDS.get(1)).timestampMillis();
        IcebergScanContext context =
                scanContext(IcebergSourceOptions.KEY_USE_SNAPSHOT_TIMESTAMP.key(), timestamp);
        Assertions.assertEquals(expectedFiles(0, 2), plannedFileNames(context));
    }

    @Test
    public void testIncrementalRangeExcludesStartSnapshotAndIncludesEnd() {
        IcebergScanContext context =
                scanContext(
                        IcebergSourceOptions.KEY_START_SNAPSHOT_ID.key(), SNAPSHOT_IDS.get(0),
                        IcebergSourceOptions.KEY_END_SNAPSHOT_ID.key(), SNAPSHOT_IDS.get(2));
        // fromSnapshotExclusive(s1) toSnapshot(s3): the appends of s2 and s3 only
        Assertions.assertEquals(expectedFiles(1, 3), plannedFileNames(context));
    }

    @Test
    public void testStartSnapshotIdWinsOverUseSnapshotIdInBatchScan() {
        // planTasks routes to IncrementalAppendScan whenever start/end is present, so the
        // use_snapshot_id option is ignored in this combination: from s1 (exclusive) to current.
        IcebergScanContext context =
                scanContext(
                        IcebergSourceOptions.KEY_START_SNAPSHOT_ID.key(), SNAPSHOT_IDS.get(0),
                        IcebergSourceOptions.KEY_USE_SNAPSHOT_ID.key(), SNAPSHOT_IDS.get(1));
        Assertions.assertEquals(expectedFiles(1, BATCH_COUNT), plannedFileNames(context));
    }

    private static List<String> plannedFileNames(IcebergScanContext context) {
        Table table = CATALOG.loadTable(TABLE);
        table.refresh();
        return IcebergScanSplitPlanner.planSplits(table, context).stream()
                .map(split -> fileName(split.splitId()))
                .sorted()
                .collect(Collectors.toList());
    }

    private static String fileName(String path) {
        int lastSeparator = Math.max(path.lastIndexOf('/'), path.lastIndexOf('\\'));
        return path.substring(lastSeparator + 1);
    }

    /**
     * Returns the sorted expected data-file names of the appended batches in the half-open batch
     * range [fromBatch, toBatch).
     */
    private static List<String> expectedFiles(int fromBatch, int toBatch) {
        List<String> names = new ArrayList<>();
        for (int batch = fromBatch; batch < toBatch; batch++) {
            names.add(String.format("datafile_batch_%s.avro", batch));
        }
        return names;
    }

    private static Map<String, Object> configs(Map<String, Object> snapshotOptions) {
        Map<String, Object> configs = new HashMap<>();
        Map<String, Object> catalogProps = new HashMap<>();
        catalogProps.put("type", "hadoop");
        catalogProps.put("warehouse", WAREHOUSE_URI);
        configs.put(IcebergCommonOptions.KEY_CATALOG_NAME.key(), "seatunnel_test");
        configs.put(IcebergCommonOptions.KEY_NAMESPACE.key(), "default");
        configs.put(IcebergCommonOptions.KEY_TABLE.key(), TABLE_NAME);
        configs.put(IcebergCommonOptions.CATALOG_PROPS.key(), catalogProps);
        if (snapshotOptions != null) {
            configs.putAll(snapshotOptions);
        }
        return configs;
    }

    /**
     * Builds a batch (non-streaming) scan context from the given option key/value pairs, going
     * through the real {@link IcebergSourceConfig} path so the option resolution is covered as
     * well.
     */
    private static IcebergScanContext scanContext(Object... optionPairs) {
        Map<String, Object> snapshotOptions = new HashMap<>();
        for (int i = 0; i < optionPairs.length; i += 2) {
            snapshotOptions.put((String) optionPairs[i], optionPairs[i + 1]);
        }
        IcebergSourceConfig sourceConfig =
                new IcebergSourceConfig(ReadonlyConfig.fromMap(configs(snapshotOptions)));
        return IcebergScanContext.scanContext(
                sourceConfig,
                sourceConfig.getTableConfig(TablePath.of("default", TABLE_NAME)),
                TABLE_OBJECT.schema());
    }
}
