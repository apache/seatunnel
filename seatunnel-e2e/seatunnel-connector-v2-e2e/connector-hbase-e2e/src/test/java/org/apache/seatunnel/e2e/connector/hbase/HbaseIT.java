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

package org.apache.seatunnel.e2e.connector.hbase;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.exception.TableAlreadyExistException;
import org.apache.seatunnel.api.table.catalog.exception.TableNotExistException;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.hbase.catalog.HbaseCatalog;
import org.apache.seatunnel.connectors.seatunnel.hbase.client.HbaseClient;
import org.apache.seatunnel.connectors.seatunnel.hbase.config.HbaseBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.hbase.config.HbaseParameters;
import org.apache.seatunnel.connectors.seatunnel.hbase.config.HbaseSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.hbase.source.HbaseSourceReader;
import org.apache.seatunnel.connectors.seatunnel.hbase.source.HbaseSourceSplit;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;

import org.apache.groovy.util.Maps;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.NamespaceDescriptor;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.util.Bytes;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.MockedStatic;
import org.testcontainers.containers.Container;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SEATUNNEL},
        disabledReason = "The hbase container authentication configuration is incorrect.")
public class HbaseIT extends TestSuiteBase implements TestResource {

    private static final String TABLE_NAME = "seatunnel_test";

    private static final String REPLAY_TABLE_NAME = "seatunnel_replayed_rows";

    private static final String ASSIGN_CF_TABLE_NAME = "assign_cf_table";

    private static final String TEST_NAMESPACE = "test";

    private static final String NAMESPACE_TABLE_NAME = "seatunnel_test_namespace";

    private static final String MULTI_TABLE_ONE_NAME = "hbase_sink_1";

    private static final String MULTI_TABLE_TWO_NAME = "hbase_sink_2";

    private static final String BINARY_ROWKEY_TABLE_NAME = "seatunnel_test_binary_rowkey";

    private static final String TINYINT_TABLE_NAME = "seatunnel_test_tinyint";

    private static final String FAMILY_NAME = "info";

    private Connection hbaseConnection;

    private Admin admin;

    private TableName table;
    private TableName tableAssign;
    private TableName namespaceTable;
    private TableName binaryRowkeyTable;
    private TableName tinyintTable;

    private HbaseCluster hbaseCluster;

    private Catalog catalog;

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        hbaseCluster = new HbaseCluster();
        hbaseConnection = hbaseCluster.startService();
        admin = hbaseConnection.getAdmin();
        // Create table for hbase sink test
        log.info("initial");
        hbaseCluster.createTable(TABLE_NAME, Arrays.asList(FAMILY_NAME));
        hbaseCluster.createTable(REPLAY_TABLE_NAME, Collections.singletonList(FAMILY_NAME));
        // Create table for hbase assign cf table sink test
        hbaseCluster.createTable(ASSIGN_CF_TABLE_NAME, Arrays.asList("cf1", "cf2"));
        table = TableName.valueOf(TABLE_NAME);
        tableAssign = TableName.valueOf(ASSIGN_CF_TABLE_NAME);
        // Create table for hbase binary rowkey sink test
        hbaseCluster.createTable(BINARY_ROWKEY_TABLE_NAME, Arrays.asList(FAMILY_NAME));
        binaryRowkeyTable = TableName.valueOf(BINARY_ROWKEY_TABLE_NAME);
        // Create table for hbase tinyint sink test
        hbaseCluster.createTable(TINYINT_TABLE_NAME, Arrays.asList(FAMILY_NAME));
        tinyintTable = TableName.valueOf(TINYINT_TABLE_NAME);

        if (Arrays.stream(admin.listNamespaceDescriptors())
                .noneMatch(descriptor -> TEST_NAMESPACE.equals(descriptor.getName()))) {
            admin.createNamespace(NamespaceDescriptor.create(TEST_NAMESPACE).build());
        }
        namespaceTable = TableName.valueOf(TEST_NAMESPACE, NAMESPACE_TABLE_NAME);
        dropTable(namespaceTable);
        hbaseCluster.createTable(namespaceTable.getNameAsString(), Arrays.asList(FAMILY_NAME));

        // Create table for hbase multi-table sink test
        hbaseCluster.createTable(MULTI_TABLE_ONE_NAME, Arrays.asList(FAMILY_NAME));
        hbaseCluster.createTable(MULTI_TABLE_TWO_NAME, Arrays.asList(FAMILY_NAME));

        Map<String, Object> config = new HashMap<>();
        config.put(HbaseBaseOptions.ZOOKEEPER_QUORUM.key(), hbaseCluster.getZookeeperQuorum());
        config.put(HbaseBaseOptions.ROWKEY_COLUMNS.key(), "id");
        config.put(HbaseSinkOptions.FAMILY_NAME.key(), Maps.of("all_columns", FAMILY_NAME));
        config.put(HbaseBaseOptions.TABLE.key(), TABLE_NAME);
        // config.put(HbaseConfig.)

        catalog =
                new HbaseCatalog(
                        "hbase",
                        "default",
                        HbaseParameters.buildWithConfig(ReadonlyConfig.fromMap(config)));
        catalog.open();
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {
        if (Objects.nonNull(admin)) {
            admin.close();
        }
        if (Objects.nonNull(catalog)) {
            catalog.close();
        }
        hbaseCluster.stopService();
    }

    @TestTemplate
    public void testHbaseSink(TestContainer container) throws IOException, InterruptedException {
        deleteData(table);
        Container.ExecResult sinkExecResult = container.executeJob("/fake-to-hbase.conf");
        Assertions.assertEquals(0, sinkExecResult.getExitCode());
        ArrayList<Result> results = readData(table);
        Assertions.assertEquals(results.size(), 5);
        Container.ExecResult sourceExecResult = container.executeJob("/hbase-to-assert.conf");
        Assertions.assertEquals(0, sourceExecResult.getExitCode());
    }

    @TestTemplate
    public void testHbaseSinkWithErrorWhenDataExists(TestContainer container)
            throws IOException, InterruptedException {
        deleteData(table);
        insertData(table);
        Assertions.assertEquals(5, countData(table));
        Container.ExecResult execResult =
                container.executeJob("/fake_to_hbase_with_error_when_data_exists.conf");
        Assertions.assertEquals(1, execResult.getExitCode());
    }

    @TestTemplate
    public void testHbaseSinkWithErrorWhenDataExistsOnEmptyTable(TestContainer container)
            throws IOException, InterruptedException {
        deleteData(table);
        Assertions.assertEquals(0, countData(table));
        Container.ExecResult execResult =
                container.executeJob("/fake_to_hbase_with_error_when_data_exists.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(5, countData(table));
    }

    @TestTemplate
    public void testHbaseSinkWithRecreateSchema(TestContainer container)
            throws IOException, InterruptedException {
        String tableName = "seatunnel_test_with_recreate_schema";
        TableName table = TableName.valueOf(tableName);
        dropTable(table);
        hbaseCluster.createTable(tableName, Arrays.asList("test_rs"));
        TableDescriptor descriptorBefore = hbaseConnection.getTable(table).getDescriptor();
        String[] familiesBefore =
                Arrays.stream(descriptorBefore.getColumnFamilies())
                        .map(f -> f.getNameAsString())
                        .toArray(String[]::new);
        Assertions.assertTrue(Arrays.equals(familiesBefore, new String[] {"test_rs"}));
        Container.ExecResult execResult =
                container.executeJob("/fake_to_hbase_with_recreate_schema.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        TableDescriptor descriptorAfter = hbaseConnection.getTable(table).getDescriptor();
        String[] familiesAfter =
                Arrays.stream(descriptorAfter.getColumnFamilies())
                        .map(f -> f.getNameAsString())
                        .toArray(String[]::new);
        Assertions.assertTrue(!Arrays.equals(familiesBefore, familiesAfter));
    }

    @TestTemplate
    public void testHbaseSinkWithDropData(TestContainer container)
            throws IOException, InterruptedException {
        deleteData(table);
        insertData(table);
        countData(table);
        Assertions.assertEquals(5, countData(table));
        Container.ExecResult execResult =
                container.executeJob("/fake_to_hbase_with_drop_data.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(5, countData(table));
    }

    @TestTemplate
    public void testHbaseSinkWithCreateWhenNotExists(TestContainer container)
            throws IOException, InterruptedException {
        TableName seatunnelTestWithCreateWhenNotExists =
                TableName.valueOf("seatunnel_test_with_create_when_not_exists");
        dropTable(seatunnelTestWithCreateWhenNotExists);
        Container.ExecResult execResult =
                container.executeJob("/fake_to_hbase_with_create_when_not_exists.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(5, countData(seatunnelTestWithCreateWhenNotExists));
    }

    @TestTemplate
    public void testHbaseSinkWithAppendData(TestContainer container)
            throws IOException, InterruptedException {
        deleteData(table);
        insertData(table);
        countData(table);
        Assertions.assertEquals(5, countData(table));
        Container.ExecResult execResult =
                container.executeJob("/fake_to_hbase_with_append_data.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(10, countData(table));
    }

    @TestTemplate
    public void testHbaseSinkWithErrorWhenNotExists(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/fake_to_hbase_with_error_when_not_exists.conf");
        Assertions.assertEquals(1, execResult.getExitCode());
    }

    @TestTemplate
    public void testHbaseSinkWithCdcRows(TestContainer container)
            throws IOException, InterruptedException {
        String tableName = "seatunnel_cdc_" + UUID.randomUUID().toString().replace("-", "");
        TableName cdcTable = TableName.valueOf(tableName);
        hbaseCluster.createTable(tableName, Arrays.asList(FAMILY_NAME, "other"));
        List<String> variables = Collections.singletonList("cdc_table=" + tableName);
        byte[] foreignFamily = Bytes.toBytes("other");
        byte[] qualifier = Bytes.toBytes("name");
        byte[] deletedKey = Bytes.toBytes("3");
        byte[] foreignValue = Bytes.toBytes("other pipeline");
        try (Table sharedTable = hbaseConnection.getTable(cdcTable)) {
            sharedTable.put(
                    new Put(deletedKey).addColumn(foreignFamily, qualifier, 1000L, foreignValue));
            Container.ExecResult execResult =
                    container.executeJob("/fake-to-hbase-with-cdc-rows.conf", variables);
            Assertions.assertEquals(0, execResult.getExitCode());

            Map<String, Map<String, byte[]>> rows = new HashMap<>();
            try (ResultScanner results =
                    sharedTable.getScanner(new Scan().addFamily(Bytes.toBytes(FAMILY_NAME)))) {
                for (Result result : results) {
                    Map<String, byte[]> cells = new HashMap<>();
                    for (Cell cell : result.listCells()) {
                        cells.put(
                                Bytes.toString(CellUtil.cloneQualifier(cell)),
                                CellUtil.cloneValue(cell));
                    }
                    rows.put(Bytes.toString(result.getRow()), cells);
                }
            }
            // id 2 is updated, BEFORE is ignored, id 4 is written, and id 3's mapped family is
            // gone.
            Assertions.assertEquals(new HashSet<>(Arrays.asList("1", "2", "4")), rows.keySet());
            Assertions.assertEquals("A", Bytes.toString(rows.get("1").get("name")));
            Assertions.assertEquals(10, Bytes.toInt(rows.get("1").get("age")));
            Assertions.assertEquals("B2", Bytes.toString(rows.get("2").get("name")));
            Assertions.assertEquals(21, Bytes.toInt(rows.get("2").get("age")));
            Assertions.assertEquals("A", Bytes.toString(rows.get("4").get("name")));
            Assertions.assertEquals(10, Bytes.toInt(rows.get("4").get("age")));
            Get foreignCell = new Get(deletedKey).addColumn(foreignFamily, qualifier);
            Assertions.assertArrayEquals(
                    foreignValue, sharedTable.get(foreignCell).getValue(foreignFamily, qualifier));

            Container.ExecResult keyOnly =
                    container.executeJob("/fake-to-hbase-with-key-only-delete.conf", variables);
            Assertions.assertNotEquals(0, keyOnly.getExitCode());
            Assertions.assertTrue(
                    (keyOnly.getStdout() + keyOnly.getStderr())
                            .contains("with no mapped column families"));
            Assertions.assertArrayEquals(
                    foreignValue, sharedTable.get(foreignCell).getValue(foreignFamily, qualifier));
        } finally {
            dropTable(cdcTable);
        }
    }

    @TestTemplate
    public void testHbaseSinkWithArray(TestContainer container)
            throws IOException, InterruptedException {
        deleteData(table);
        Container.ExecResult execResult = container.executeJob("/fake-to-hbase-array.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Table hbaseTable = hbaseConnection.getTable(table);
        Scan scan = new Scan();
        ResultScanner scanner = hbaseTable.getScanner(scan);
        ArrayList<Result> results = new ArrayList<>();
        for (Result result : scanner) {
            String rowKey = Bytes.toString(result.getRow());
            for (Cell cell : result.listCells()) {
                String columnName = Bytes.toString(CellUtil.cloneQualifier(cell));
                String value = Bytes.toString(CellUtil.cloneValue(cell));
                if ("A".equals(rowKey) && "info:c_array_string".equals(columnName)) {
                    Assertions.assertEquals(value, "\"a\",\"b\",\"c\"");
                }
                if ("B".equals(rowKey) && "info:c_array_int".equals(columnName)) {
                    Assertions.assertEquals(value, "4,5,6");
                }
            }
            results.add(result);
        }
        Assertions.assertEquals(results.size(), 3);
        scanner.close();
    }

    @TestTemplate
    public void testHbaseSinkWithDateTimeDecimal(TestContainer container)
            throws IOException, InterruptedException {
        deleteData(table);
        Container.ExecResult sinkExecResult =
                container.executeJob("/fake-to-hbase-with-date-time-decimal.conf");
        Assertions.assertEquals(0, sinkExecResult.getExitCode());
        Container.ExecResult sourceExecResult =
                container.executeJob("/hbase-to-assert-with-date-time-decimal.conf");
        Assertions.assertEquals(0, sourceExecResult.getExitCode());
    }

    @TestTemplate
    public void testHbaseSinkWithTinyint(TestContainer container)
            throws IOException, InterruptedException {
        deleteData(tinyintTable);
        Container.ExecResult sinkExecResult =
                container.executeJob("/fake-to-hbase-with-tinyint.conf");
        Assertions.assertEquals(0, sinkExecResult.getExitCode());
        // The HBase source decodes a TINYINT from a single byte, so the sink must store exactly one
        // byte. A two byte encoding (the bug) makes 5 read back as 0 and -5 read back as -1.
        assertTinyintCellBytes("1", "c_tiny_positive", (byte) 5);
        assertTinyintCellBytes("1", "c_tiny_negative", (byte) -5);
        Container.ExecResult sourceExecResult =
                container.executeJob("/hbase-to-assert-with-tinyint.conf");
        Assertions.assertEquals(0, sourceExecResult.getExitCode());
    }

    private void assertTinyintCellBytes(String rowKey, String qualifier, byte expected)
            throws IOException {
        Table hbaseTable = hbaseConnection.getTable(tinyintTable);
        Result result = hbaseTable.get(new Get(Bytes.toBytes(rowKey)));
        Cell cell =
                result.getColumnLatestCell(Bytes.toBytes(FAMILY_NAME), Bytes.toBytes(qualifier));
        Assertions.assertNotNull(
                cell, "Missing cell " + FAMILY_NAME + ":" + qualifier + " for row " + rowKey);
        Assertions.assertArrayEquals(
                new byte[] {expected},
                CellUtil.cloneValue(cell),
                "TINYINT must be stored as exactly one byte for row "
                        + rowKey
                        + " column "
                        + qualifier);
    }

    @TestTemplate
    public void testHbaseSinkWithBinaryRowkey(TestContainer container)
            throws IOException, InterruptedException {
        deleteData(binaryRowkeyTable);
        Container.ExecResult execResult = container.executeJob("/fake-to-hbase-binary-rowkey.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        ArrayList<Result> results = readData(binaryRowkeyTable);
        Assertions.assertEquals(3, results.size());
        Set<String> actualRowKeys = new HashSet<>();
        for (Result result : results) {
            actualRowKeys.add(Bytes.toStringBinary(result.getRow()));
        }
        Set<String> expectedRowKeys =
                new HashSet<>(
                        Arrays.asList(
                                Bytes.toStringBinary(new byte[] {0x00, 0x01, 0x02, 0x03}),
                                Bytes.toStringBinary(
                                        new byte[] {(byte) 0xFF, (byte) 0xFE, 0x0A, 0x0B}),
                                Bytes.toStringBinary(new byte[] {0x10, 0x20, 0x30, 0x40, 0x50})));
        Assertions.assertEquals(expectedRowKeys, actualRowKeys);
    }

    @TestTemplate
    public void testHbaseSinkAssignCfSink(TestContainer container)
            throws IOException, InterruptedException {
        deleteData(tableAssign);

        Container.ExecResult sinkExecResult = container.executeJob("/fake-to-assign-cf-hbase.conf");
        Assertions.assertEquals(0, sinkExecResult.getExitCode());

        Table hbaseTable = hbaseConnection.getTable(tableAssign);
        Scan scan = new Scan();
        ResultScanner scanner = hbaseTable.getScanner(scan);
        ArrayList<Result> results = new ArrayList<>();
        for (Result result : scanner) {
            results.add(result);
        }

        Assertions.assertEquals(results.size(), 5);

        if (scanner != null) {
            scanner.close();
        }
        int cf1Count = 0;
        int cf2Count = 0;

        for (Result result : results) {
            for (Cell cell : result.listCells()) {
                String family = Bytes.toString(CellUtil.cloneFamily(cell));
                if ("cf1".equals(family)) {
                    cf1Count++;
                }
                if ("cf2".equals(family)) {
                    cf2Count++;
                }
            }
        }
        // check cf1 and cf2
        Assertions.assertEquals(cf1Count, 5);
        Assertions.assertEquals(cf2Count, 5);
        // The writer resolves family and qualifier bytes once per writer, so check the exact
        // family:qualifier mapping and value that the real server stores for every row.
        for (Result result : results) {
            byte[] doubleValue = result.getValue(Bytes.toBytes("cf1"), Bytes.toBytes("c_double"));
            byte[] bigintValue = result.getValue(Bytes.toBytes("cf2"), Bytes.toBytes("c_bigint"));
            Assertions.assertNotNull(doubleValue, "missing cf1:c_double cell");
            Assertions.assertNotNull(bigintValue, "missing cf2:c_bigint cell");
            Assertions.assertEquals(1, result.getFamilyMap(Bytes.toBytes("cf1")).size());
            Assertions.assertEquals(1, result.getFamilyMap(Bytes.toBytes("cf2")).size());
        }
    }

    @TestTemplate
    public void testHbaseMultiTableSink(TestContainer container)
            throws IOException, InterruptedException {
        TableName multiTable1 = TableName.valueOf(MULTI_TABLE_ONE_NAME);
        TableName multiTable2 = TableName.valueOf(MULTI_TABLE_TWO_NAME);
        deleteData(multiTable1);
        deleteData(multiTable2);
        Container.ExecResult sinkExecResult =
                container.executeJob("/fake-to-hbase-with-multipletable.conf");
        Assertions.assertEquals(0, sinkExecResult.getExitCode());
        ArrayList<Result> results = readData(multiTable1);
        Assertions.assertEquals(results.size(), 1);
        results = readData(multiTable2);
        Assertions.assertEquals(results.size(), 1);
    }

    @TestTemplate
    public void testHbaseSourceWithBatchQuery(TestContainer container) throws Exception {
        fakeToHbase(container);
        TableName destination = TableName.valueOf(REPLAY_TABLE_NAME);
        deleteData(destination);
        List<Result> expected = readData(table);
        interruptFirstRow(expected.get(0));

        // A bounded scan restarts at the split boundary. The Assert sink counts every emission,
        // including duplicates that a put to the same HBase key would overwrite.
        Container.ExecResult sourceExecResult =
                container.executeJob("/hbase-source-to-assert-with-batch-query.conf");
        Assertions.assertEquals(0, sourceExecResult.getExitCode(), sourceExecResult.getStderr());
        List<Result> actual = readData(destination);
        Assertions.assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            Result source = expected.get(i);
            Result replay = actual.get(i);
            Assertions.assertArrayEquals(source.getRow(), replay.getRow());
            Assertions.assertEquals(7, source.size());
            Assertions.assertEquals(source.size(), replay.size());
            for (Cell cell : source.rawCells()) {
                String field = FAMILY_NAME + ":" + Bytes.toString(CellUtil.cloneQualifier(cell));
                Assertions.assertArrayEquals(
                        CellUtil.cloneValue(cell),
                        replay.getValue(Bytes.toBytes(FAMILY_NAME), Bytes.toBytes(field)),
                        Bytes.toString(source.getRow()) + " " + field);
            }
        }
    }

    private void interruptFirstRow(Result expected) throws Exception {
        HbaseParameters parameters = HbaseParameters.builder().table(TABLE_NAME).batch(2).build();
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {
                            "rowkey", "info:age", "info:c_double", "info:c_boolean",
                            "info:c_bigint", "info:c_smallint", "info:c_tinyint", "info:c_float"
                        },
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE,
                            BasicType.INT_TYPE,
                            BasicType.DOUBLE_TYPE,
                            BasicType.BOOLEAN_TYPE,
                            BasicType.LONG_TYPE,
                            BasicType.SHORT_TYPE,
                            BasicType.BYTE_TYPE,
                            BasicType.FLOAT_TYPE
                        });
        HbaseClient client = mock(HbaseClient.class);
        ResultScanner interrupted = mock(ResultScanner.class, CALLS_REAL_METHODS);
        try (Table source = hbaseConnection.getTable(table);
                ResultScanner scanner = source.getScanner(new Scan().setBatch(2));
                MockedStatic<HbaseClient> factory = mockStatic(HbaseClient.class)) {
            Result fragment = scanner.next();
            Assertions.assertArrayEquals(expected.getRow(), fragment.getRow());
            Assertions.assertEquals(2, fragment.size());
            Assertions.assertTrue(fragment.mayHaveMoreCellsInRow());
            when(interrupted.next())
                    .thenReturn(fragment)
                    .thenThrow(new IOException("scan interrupted"));
            when(client.scan(any(), any(), anyList())).thenReturn(interrupted);
            factory.when(() -> HbaseClient.createInstance(parameters)).thenReturn(client);
            try (HbaseSourceReader reader =
                    new HbaseSourceReader(parameters, mock(SourceReader.Context.class), rowType)) {
                reader.addSplits(
                        Collections.singletonList(
                                new HbaseSourceSplit(0, new byte[0], new byte[0])));
                Collector<SeaTunnelRow> output = mock(Collector.class);
                when(output.getCheckpointLock()).thenReturn(new Object());
                Assertions.assertThrows(UncheckedIOException.class, () -> reader.pollNext(output));
                verify(interrupted).close();
                verify(output, never()).collect(any(SeaTunnelRow.class));
            }
        }
    }

    @TestTemplate
    public void testHbaseSourceWithStartEndInclusive(TestContainer container)
            throws IOException, InterruptedException {
        fakeToHbaseArray(container);
        Container.ExecResult sourceExecResult =
                container.executeJob("/hbase-source-with-start-end-inclusive.conf");
        Assertions.assertEquals(0, sourceExecResult.getExitCode());
    }

    @TestTemplate
    public void testHbaseSourceWithDefaultInclusive(TestContainer container)
            throws IOException, InterruptedException {
        fakeToHbaseArray(container);
        Container.ExecResult sourceExecResult =
                container.executeJob("/hbase-source-with-default-inclusive.conf");
        Assertions.assertEquals(0, sourceExecResult.getExitCode());
    }

    @TestTemplate
    public void testCatalog(TestContainer container) {
        // create exiting table
        Assertions.assertThrows(
                TableAlreadyExistException.class,
                () -> catalog.createTable(TablePath.of("", "", TABLE_NAME), null, false));
        Assertions.assertDoesNotThrow(
                () -> catalog.createTable(TablePath.of("", "", TABLE_NAME), null, true));
        // drop table
        Assertions.assertDoesNotThrow(
                () -> catalog.createTable(TablePath.of("", "", "tmp"), null, false));
        Assertions.assertDoesNotThrow(() -> catalog.dropTable(TablePath.of("", "", "tmp"), false));
        Assertions.assertThrows(
                TableNotExistException.class,
                () -> catalog.dropTable(TablePath.of("", "", "tmp"), false));
    }

    @TestTemplate
    public void testHbaseSourceWithStartRowKey(TestContainer container)
            throws IOException, InterruptedException {
        fakeToHbaseArray(container);
        Container.ExecResult sourceExecResult =
                container.executeJob("/hbase-source-with-start-rowkey.conf");
        Assertions.assertEquals(0, sourceExecResult.getExitCode());
    }

    @TestTemplate
    public void testHbaseSourceWithEndRowKey(TestContainer container)
            throws IOException, InterruptedException {
        fakeToHbaseArray(container);
        Container.ExecResult sourceExecResult =
                container.executeJob("/hbase-source-with-end-rowkey.conf");
        Assertions.assertEquals(0, sourceExecResult.getExitCode());
    }

    @TestTemplate
    public void testHbaseSourceWithRowKeyRange(TestContainer container)
            throws IOException, InterruptedException {
        fakeToHbaseArray(container);
        Container.ExecResult sourceExecResult =
                container.executeJob("/hbase-source-with-rowkey-range.conf");
        Assertions.assertEquals(0, sourceExecResult.getExitCode());
    }

    @TestTemplate
    public void testHbaseSourceWithNamespace(TestContainer container)
            throws IOException, InterruptedException {
        deleteData(namespaceTable);
        insertData(namespaceTable);
        Container.ExecResult sourceExecResult =
                container.executeJob("/hbase-source-with-namespace.conf");
        Assertions.assertEquals(0, sourceExecResult.getExitCode());
    }

    @TestTemplate
    public void testHbaseSourceWithTimeRange(TestContainer container)
            throws IOException, InterruptedException {
        // The deleteData() uses Delete without timestamp, which will create a tombstone with "now"
        // timestamp.
        // To avoid the tombstone masking our test data, we write the test versions with a newer
        // timestamp.
        long baseTimestamp = System.currentTimeMillis() + 10000L;
        long minTimestamp = baseTimestamp + 1000L;
        long maxTimestamp = baseTimestamp + 3000L;
        fakeToHbaseWithTimestamp(minTimestamp, maxTimestamp);
        Container.ExecResult sourceExecResult =
                container.executeJob(
                        "/hbase-source-with-time-range.conf",
                        Arrays.asList("min_ts=" + minTimestamp, "max_ts=" + maxTimestamp));
        Assertions.assertEquals(0, sourceExecResult.getExitCode());
    }

    private void fakeToHbase(TestContainer container) throws IOException, InterruptedException {
        deleteData(table);
        Container.ExecResult sinkExecResult = container.executeJob("/fake-to-hbase.conf");
        Assertions.assertEquals(0, sinkExecResult.getExitCode());
        Table hbaseTable = hbaseConnection.getTable(table);
        Scan scan = new Scan();
        ResultScanner scanner = hbaseTable.getScanner(scan);
        ArrayList<Result> results = new ArrayList<>();
        for (Result result : scanner) {
            results.add(result);
        }
        Assertions.assertEquals(results.size(), 5);
        scanner.close();
    }

    private void dropTable(TableName tableName) throws IOException {
        if (admin.tableExists(tableName)) {
            admin.disableTable(tableName);
            admin.deleteTable(tableName);
        }
    }

    private void deleteData(TableName table) throws IOException {
        Table hbaseTable = hbaseConnection.getTable(table);
        Scan scan = new Scan();
        ResultScanner scanner = hbaseTable.getScanner(scan);
        // Delete the data generated by the test
        for (Result result = scanner.next(); result != null; result = scanner.next()) {
            Delete deleteRow = new Delete(result.getRow());
            hbaseTable.delete(deleteRow);
        }
    }

    private void insertData(TableName table) throws IOException {
        Table hbaseTable = hbaseConnection.getTable(table);
        for (int i = 0; i < 5; i++) {
            String rowKey = "row" + UUID.randomUUID();
            String value = "value" + i;
            hbaseTable.put(
                    new Put(Bytes.toBytes(rowKey))
                            .addColumn(
                                    Bytes.toBytes(FAMILY_NAME),
                                    Bytes.toBytes("name"),
                                    Bytes.toBytes(value)));
        }
    }

    private void fakeToHbaseArray(TestContainer container)
            throws IOException, InterruptedException {
        deleteData(table);
        Container.ExecResult sinkExecResult = container.executeJob("/fake-to-hbase-array.conf");
        Assertions.assertEquals(0, sinkExecResult.getExitCode());
        Table hbaseTable = hbaseConnection.getTable(table);
        Scan scan = new Scan();
        ResultScanner scanner = hbaseTable.getScanner(scan);
        ArrayList<Result> results = new ArrayList<>();
        for (Result result : scanner) {
            results.add(result);
        }
        Assertions.assertEquals(results.size(), 3);
        scanner.close();
    }

    private void fakeToHbaseWithTimestamp(long minTimestamp, long maxTimestamp) throws IOException {
        deleteData(table);
        Table hbaseTable = hbaseConnection.getTable(table);
        Put putA =
                new Put(Bytes.toBytes("A"))
                        .addColumn(
                                Bytes.toBytes(FAMILY_NAME),
                                Bytes.toBytes("score"),
                                minTimestamp,
                                Bytes.toBytes(100));
        Put putB =
                new Put(Bytes.toBytes("B"))
                        .addColumn(
                                Bytes.toBytes(FAMILY_NAME),
                                Bytes.toBytes("score"),
                                minTimestamp + 1000L,
                                Bytes.toBytes(200));
        Put putC =
                new Put(Bytes.toBytes("C"))
                        .addColumn(
                                Bytes.toBytes(FAMILY_NAME),
                                Bytes.toBytes("score"),
                                maxTimestamp,
                                Bytes.toBytes(300));
        hbaseTable.put(Arrays.asList(putA, putB, putC));
        Assertions.assertEquals(3, countData(table));
    }

    private int countData(TableName table) throws IOException {
        Table hbaseTable = hbaseConnection.getTable(table);
        Scan scan = new Scan();
        ResultScanner scanner = hbaseTable.getScanner(scan);
        int count = 0;
        for (Result result = scanner.next(); result != null; result = scanner.next()) {
            count++;
        }
        scanner.close();
        return count;
    }

    public ArrayList<Result> readData(TableName table) throws IOException {
        Table hbaseTable = hbaseConnection.getTable(table);
        Scan scan = new Scan();
        ResultScanner scanner = hbaseTable.getScanner(scan);
        ArrayList<Result> results = new ArrayList<>();
        for (Result result : scanner) {
            results.add(result);
        }
        scanner.close();
        return results;
    }
}
