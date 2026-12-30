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

package org.apache.seatunnel.connectors.seatunnel.paimon.source;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.source.converter.SqlToPaimonPredicateConverter;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class PaimonDynamicOptionsTest {

    @Test
    public void testNotBetweenReadsExactRowsThroughSource(@TempDir Path directory)
            throws Exception {
        assertEquals(
                Arrays.asList("[0]", "[4]"),
                readThroughSource(
                        directory,
                        appendTable("avro").column("v", DataTypes.INT()).build(),
                        "SELECT v FROM test_table WHERE v NOT BETWEEN 1 AND 3",
                        GenericRow.of(0),
                        GenericRow.of(1),
                        GenericRow.of(2),
                        GenericRow.of(3),
                        GenericRow.of(4),
                        GenericRow.of((Object) null)));
    }

    private static Schema.Builder appendTable(String format) {
        return Schema.newBuilder().option("bucket", "-1").option("file.format", format);
    }

    /** Writes the rows to a real local table and returns the rows the source emits, sorted. */
    private static List<String> readThroughSource(
            Path directory, Schema schema, String query, GenericRow... rows) throws Exception {
        Options options = new Options();
        options.set("warehouse", directory.toUri().toString());
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("test_db", false);
            Identifier id = Identifier.create("test_db", "test_table");
            catalog.createTable(id, schema, false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
            try (BatchTableWrite writer = writeBuilder.newWrite();
                    BatchTableCommit commit = writeBuilder.newCommit()) {
                for (GenericRow row : rows) {
                    writer.write(row);
                }
                commit.commit(writer.prepareCommit());
            }
            Map<String, Object> config = new HashMap<>();
            config.put("warehouse", directory.toUri().toString());
            config.put("database", "test_db");
            config.put("table", "test_table");
            config.put("query", query);
            ReadonlyConfig readonlyConfig = ReadonlyConfig.fromMap(config);
            try (PaimonCatalog sourceCatalog = new PaimonCatalog("paimon", readonlyConfig)) {
                sourceCatalog.open();
                PaimonSource source = new PaimonSource(readonlyConfig, sourceCatalog);
                source.setJobContext(new JobContext().setJobMode(JobMode.BATCH));
                SourceReader.Context readerContext = mock(SourceReader.Context.class);
                when(readerContext.getBoundedness()).thenReturn(Boundedness.BOUNDED);
                SourceReader<SeaTunnelRow, PaimonSourceSplit> reader =
                        source.createReader(readerContext);
                SourceSplitEnumerator.Context<PaimonSourceSplit> context =
                        mock(SourceSplitEnumerator.Context.class);
                when(context.currentParallelism()).thenReturn(1);
                when(context.registeredReaders()).thenReturn(Collections.singleton(0));
                List<PaimonSourceSplit> splits = new ArrayList<>();
                doAnswer(
                                call -> {
                                    splits.addAll(call.getArgument(1));
                                    return null;
                                })
                        .when(context)
                        .assignSplit(eq(0), anyList());
                SourceSplitEnumerator<PaimonSourceSplit, PaimonSourceState> enumerator =
                        source.createEnumerator(context);
                try {
                    enumerator.open();
                    enumerator.registerReader(0);
                    enumerator.run();
                    assertTrue(!splits.isEmpty());
                    reader.open();
                    reader.addSplits(splits);
                    reader.handleNoMoreSplits();
                    List<String> actual = new ArrayList<>();
                    Collector<SeaTunnelRow> collector = mock(Collector.class);
                    when(collector.getCheckpointLock()).thenReturn(new Object());
                    doAnswer(
                                    call -> {
                                        SeaTunnelRow row = call.getArgument(0);
                                        actual.add(Arrays.toString(row.getFields()));
                                        return null;
                                    })
                            .when(collector)
                            .collect(any(SeaTunnelRow.class));
                    for (int i = 0; i < splits.size(); i++) {
                        reader.pollNext(collector);
                    }
                    Collections.sort(actual);
                    return actual;
                } finally {
                    reader.close();
                    enumerator.close();
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"avro", "orc", "parquet"})
    public void testFilterOnColumnsThatAreNotSelected(String format, @TempDir Path directory)
            throws Exception {
        String[][] cases = {
            {"SELECT id FROM test_table WHERE v = 'b'", "[[2]]"},
            {"SELECT id FROM test_table WHERE v IN ('a', 'c')", "[[1], [3]]"},
            {"SELECT id FROM test_table WHERE v IS NULL", "[[4]]"},
            {"SELECT id FROM test_table WHERE v = 'b' OR id = 3", "[[2], [3]]"},
            {"SELECT id FROM test_table WHERE n > 10 AND v <> 'b'", "[[3]]"},
            {"SELECT n, id FROM test_table WHERE v = 'b'", "[[20, 2]]"},
            {"SELECT v FROM test_table WHERE v = 'b'", "[[b]]"},
            {"SELECT * FROM test_table WHERE v = 'b'", "[[2, b, 20]]"},
            {"SELECT id FROM test_table", "[[1], [2], [3], [4]]"}
        };
        for (int i = 0; i < cases.length; i++) {
            List<String> actual =
                    readThroughSource(
                            directory.resolve(String.valueOf(i)),
                            appendTable(format)
                                    .column("id", DataTypes.INT())
                                    .column("v", DataTypes.STRING())
                                    .column("n", DataTypes.INT())
                                    .build(),
                            cases[i][0],
                            GenericRow.of(1, BinaryString.fromString("a"), 10),
                            GenericRow.of(2, BinaryString.fromString("b"), 20),
                            GenericRow.of(3, BinaryString.fromString("c"), 30),
                            GenericRow.of(4, null, 40));
            assertEquals(cases[i][1], actual.toString(), cases[i][0]);
        }
    }

    @Test
    public void testNotBetweenBoundariesAndNull() {
        assertIntPredicate(
                "v BETWEEN 1 AND 3", new boolean[] {false, true, true, true, false, false});
        assertIntPredicate(
                "v NOT BETWEEN 1 AND 3", new boolean[] {true, false, false, false, true, false});
        assertIntPredicate(
                "v NOT BETWEEN 2 AND 2", new boolean[] {true, true, false, true, true, false});
        assertIntPredicate(
                "v NOT BETWEEN 3 AND 1", new boolean[] {true, true, true, true, true, false});
    }

    @Test
    public void testNotBetweenCombinedConditions() {
        assertIntPredicate(
                "v NOT BETWEEN 1 AND 3 AND v > 0",
                new boolean[] {false, false, false, false, true, false});
        assertIntPredicate(
                "v NOT BETWEEN 1 AND 3 OR v = 2",
                new boolean[] {true, false, true, false, true, false});
        assertIntPredicate(
                "(v NOT BETWEEN 1 AND 3) OR v IS NULL",
                new boolean[] {true, false, false, false, true, true});
    }

    private void assertIntPredicate(String condition, boolean[] expected) {
        RowType rowType = RowType.of(new DataType[] {DataTypes.INT()}, new String[] {"v"});
        Predicate predicate =
                SqlToPaimonPredicateConverter.convertSqlWhereToPaimonPredicate(
                        rowType,
                        SqlToPaimonPredicateConverter.convertToPlainSelect(
                                "SELECT v FROM t WHERE " + condition));
        Integer[] values = {0, 1, 2, 3, 4, null};
        for (int i = 0; i < values.length; i++) {
            assertEquals(
                    expected[i],
                    predicate.test(GenericRow.of(values[i])),
                    condition + ": " + values[i]);
        }
    }

    @Test
    public void testParseDynamicOptionsWithIncrementalTimestamp() {
        String query =
                "SELECT * FROM table /*+ OPTIONS('incremental-between-timestamp' = '2025-03-12 00:00:00,2025-03-12 00:08:00') */ WHERE int_col > 3";
        Map<String, String> dynamicOptions =
                SqlToPaimonPredicateConverter.parseDynamicOptions(query);
        assertEquals(1, dynamicOptions.size());
        assertTrue(dynamicOptions.containsKey("incremental-between-timestamp"));
        assertEquals(
                "2025-03-12 00:00:00,2025-03-12 00:08:00",
                dynamicOptions.get("incremental-between-timestamp"));
    }

    @Test
    public void testParseDynamicOptionsWithScanTag() {
        String query =
                "SELECT * FROM table /*+ OPTIONS('scan.tag-name' = 'my-tag') */ WHERE int_col > 3";
        Map<String, String> dynamicOptions =
                SqlToPaimonPredicateConverter.parseDynamicOptions(query);
        assertEquals(1, dynamicOptions.size());
        assertTrue(dynamicOptions.containsKey("scan.tag-name"));
        assertEquals("my-tag", dynamicOptions.get("scan.tag-name"));
    }

    @Test
    public void testParseDynamicOptionsWithMultipleOptions() {
        String query =
                "SELECT * FROM table /*+ OPTIONS('incremental-between-timestamp' = '2025-03-12 00:00:00,2025-03-12 00:08:00', 'scan.tag-name' = 'my-tag', 'scan.snapshot-id' = '123') */ WHERE int_col > 3";
        Map<String, String> dynamicOptions =
                SqlToPaimonPredicateConverter.parseDynamicOptions(query);
        assertEquals(3, dynamicOptions.size());
        assertTrue(dynamicOptions.containsKey("incremental-between-timestamp"));
        assertTrue(dynamicOptions.containsKey("scan.tag-name"));
        assertTrue(dynamicOptions.containsKey("scan.snapshot-id"));
        assertEquals(
                "2025-03-12 00:00:00,2025-03-12 00:08:00",
                dynamicOptions.get("incremental-between-timestamp"));
        assertEquals("my-tag", dynamicOptions.get("scan.tag-name"));
        assertEquals("123", dynamicOptions.get("scan.snapshot-id"));
    }

    @Test
    public void testParseDynamicOptionsWithNoOptions() {
        String query = "SELECT * FROM table WHERE int_col > 3";
        Map<String, String> dynamicOptions =
                SqlToPaimonPredicateConverter.parseDynamicOptions(query);
        assertTrue(dynamicOptions.isEmpty());
    }

    @Test
    public void testParseDynamicOptionsWithEmptyOptions() {
        String query = "SELECT * FROM table /*+ OPTIONS() */ WHERE int_col > 3";
        Map<String, String> dynamicOptions =
                SqlToPaimonPredicateConverter.parseDynamicOptions(query);
        assertTrue(dynamicOptions.isEmpty());
    }
}
