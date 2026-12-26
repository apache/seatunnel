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

package org.apache.seatunnel.connectors.seatunnel.iceberg.source.enumerator;

import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergCommonOptions;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.iceberg.source.enumerator.scan.IcebergStreamScanStrategy;
import org.apache.seatunnel.connectors.seatunnel.iceberg.source.split.IcebergFileScanTaskSplit;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

class IcebergSplitEnumeratorTest {
    private static final TablePath PATH = TablePath.of("default", "source");
    private static final Schema SCHEMA =
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private final IllegalStateException failure =
            new IllegalStateException("injected assignment failure");
    private final List<String> events = new ArrayList<>();
    private final Set<Integer> readers = new LinkedHashSet<>();
    private final CatalogTable source = Mockito.mock(CatalogTable.class);
    private final SourceSplitEnumerator.Context<IcebergFileScanTaskSplit> context =
            Mockito.mock(SourceSplitEnumerator.Context.class);
    private IcebergSourceConfig config;
    private int failingReader = -1;

    @BeforeEach
    void setUp() {
        Map<String, String> properties =
                Map.of(CatalogProperties.CATALOG_IMPL, InMemoryCatalog.class.getName());
        Map<String, Object> options =
                Map.of(
                        IcebergCommonOptions.KEY_CATALOG_NAME.key(), "seatunnel",
                        IcebergCommonOptions.KEY_NAMESPACE.key(), PATH.getDatabaseName(),
                        IcebergCommonOptions.KEY_TABLE.key(), PATH.getTableName(),
                        IcebergCommonOptions.CATALOG_PROPS.key(), properties,
                        IcebergSourceOptions.KEY_STREAM_SCAN_STRATEGY.key(),
                                IcebergStreamScanStrategy.TABLE_SCAN_THEN_INCREMENTAL.name());
        config = new IcebergSourceConfig(ReadonlyConfig.fromMap(options));
        Mockito.when(source.getTablePath()).thenReturn(PATH);
        readers.add(0);
        Mockito.when(context.registeredReaders()).thenReturn(readers);
        Mockito.when(context.currentParallelism()).thenAnswer(invocation -> readers.size());
        Mockito.doAnswer(
                        invocation -> {
                            int reader = invocation.getArgument(0);
                            List<IcebergFileScanTaskSplit> splits = invocation.getArgument(1);
                            if (reader == failingReader) {
                                failingReader = -1;
                                throw failure;
                            }
                            for (IcebergFileScanTaskSplit split : splits) {
                                events.add(reader + ":" + split.splitId());
                            }
                            return null;
                        })
                .when(context)
                .assignSplit(Mockito.anyInt(), Mockito.anyList());
        Mockito.doAnswer(invocation -> events.add("end:" + invocation.getArgument(0)))
                .when(context)
                .signalNoMoreSplits(Mockito.anyInt());
    }

    private IcebergBatchSplitEnumerator batch(IcebergSplitEnumeratorState state) {
        return new IcebergBatchSplitEnumerator(
                context,
                config,
                Map.of(PATH, source),
                Map.of(PATH, Pair.of(SCHEMA, SCHEMA)),
                state);
    }

    // Planning only needs file metadata. Keep it in memory to avoid native Hadoop tools on Windows.
    private void seed(AbstractSplitEnumerator enumerator, String... paths) {
        InMemoryCatalog catalog = (InMemoryCatalog) enumerator.icebergCatalog;
        TableIdentifier id = TableIdentifier.of(PATH.getDatabaseName(), PATH.getTableName());
        catalog.createNamespace(id.namespace());
        Table table = catalog.createTable(id, SCHEMA);
        AppendFiles append = table.newAppend();
        for (String path : paths) {
            append.appendFile(
                    DataFiles.builder(table.spec())
                            .withPath(path)
                            .withRecordCount(1)
                            .withFileSizeInBytes(10)
                            .build());
        }
        append.commit();
        enumerator.open();
    }

    private IcebergFileScanTaskSplit onlyPending(IcebergSplitEnumeratorState state, int reader) {
        Assertions.assertTrue(state.getPendingTables().isEmpty());
        Assertions.assertEquals(Set.of(reader), state.getPendingSplits().keySet());
        List<IcebergFileScanTaskSplit> pending = state.getPendingSplits().get(reader);
        Assertions.assertEquals(1, pending.size());
        return pending.get(0);
    }

    @Test
    void deliversBeforeSignalingCompletion() throws Exception {
        try (IcebergBatchSplitEnumerator enumerator = batch(null)) {
            seed(enumerator, "0.parquet");
            enumerator.run();
            Assertions.assertEquals(List.of("0:0.parquet", "end:0"), events);
            Assertions.assertTrue(enumerator.snapshotState(1L).getPendingSplits().isEmpty());
        }
    }

    @Test
    void retriesLastTableWithoutSignalingEarly() throws Exception {
        try (IcebergBatchSplitEnumerator enumerator = batch(null)) {
            seed(enumerator, "0.parquet");
            failingReader = 0;
            Assertions.assertSame(
                    failure, Assertions.assertThrows(IllegalStateException.class, enumerator::run));
            Assertions.assertTrue(events.isEmpty());
            Assertions.assertEquals(
                    "0.parquet", onlyPending(enumerator.snapshotState(1L), 0).splitId());

            enumerator.run();
            Assertions.assertEquals(List.of("0:0.parquet", "end:0"), events);
            Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplits().isEmpty());
        }
    }

    @Test
    void restoresOnlyTheFailedReadersBatch() throws Exception {
        readers.add(1);
        IcebergSplitEnumeratorState state;
        try (IcebergBatchSplitEnumerator enumerator = batch(null)) {
            // Both odd-numbered files hash to reader 1 and must survive as one failed batch.
            seed(enumerator, "0.parquet", "1.parquet", "3.parquet");
            failingReader = 1;
            Assertions.assertSame(
                    failure, Assertions.assertThrows(IllegalStateException.class, enumerator::run));
            Assertions.assertEquals(List.of("0:0.parquet"), events);
            state = enumerator.snapshotState(1L);
            Assertions.assertTrue(state.getPendingTables().isEmpty());
            Assertions.assertEquals(Set.of(1), state.getPendingSplits().keySet());
            Assertions.assertEquals(
                    List.of("1.parquet", "3.parquet"),
                    state.getPendingSplits().get(1).stream()
                            .map(IcebergFileScanTaskSplit::splitId)
                            .sorted()
                            .collect(Collectors.toList()));
        }
        try (IcebergBatchSplitEnumerator restored = batch(state)) {
            restored.open();
            restored.run();
            Assertions.assertEquals(5, events.size());
            Assertions.assertEquals(
                    List.of("1:1.parquet", "1:3.parquet"),
                    events.subList(1, 3).stream().sorted().collect(Collectors.toList()));
            Assertions.assertEquals(List.of("end:0", "end:1"), events.subList(3, 5));
            Assertions.assertTrue(restored.snapshotState(2L).getPendingSplits().isEmpty());
        }
    }

    @Test
    void restoresLegacySplitWithItsOffsetAndTablePath() throws Exception {
        IcebergFileScanTaskSplit legacy;
        try (IcebergBatchSplitEnumerator enumerator = batch(null)) {
            seed(enumerator, "0.parquet");
            try (var files = enumerator.loadTable(PATH).newScan().planFiles()) {
                legacy = new IcebergFileScanTaskSplit(null, files.iterator().next(), 7L);
            }
        }
        IcebergSplitEnumeratorState state =
                new IcebergSplitEnumeratorState(List.of(), Map.of(0, List.of(legacy)));
        try (IcebergBatchSplitEnumerator restored = batch(state)) {
            IcebergFileScanTaskSplit split = onlyPending(restored.snapshotState(1L), 0);
            Assertions.assertEquals(PATH, split.getTablePath());
            Assertions.assertEquals(legacy.splitId(), split.splitId());
            Assertions.assertEquals(7L, split.getRecordOffset());
        }
    }

    @Test
    void retainsReturnedSplitsAcrossFailedReassignments() throws Exception {
        try (IcebergBatchSplitEnumerator enumerator = batch(null)) {
            seed(enumerator, "0.parquet");
            Table table = enumerator.loadTable(PATH);
            try (var files = table.newScan().planFiles()) {
                IcebergFileScanTaskSplit split =
                        new IcebergFileScanTaskSplit(PATH, files.iterator().next());
                failingReader = 0;
                Assertions.assertSame(
                        failure,
                        Assertions.assertThrows(
                                IllegalStateException.class,
                                () -> enumerator.addSplitsBack(List.of(split), 0)));
                failingReader = 0;
                Assertions.assertSame(
                        failure,
                        Assertions.assertThrows(
                                IllegalStateException.class, () -> enumerator.registerReader(0)));
                Assertions.assertTrue(events.isEmpty());
                Assertions.assertEquals(
                        Map.of(0, List.of(split)), enumerator.snapshotState(1L).getPendingSplits());
                enumerator.registerReader(0);
                Assertions.assertEquals(List.of("0:0.parquet"), events);
                Assertions.assertTrue(enumerator.snapshotState(2L).getPendingSplits().isEmpty());
            }
        }
    }

    @Test
    void streamingRetriesOnNextScanWithoutNewFiles() throws Exception {
        IcebergSourceConfig streaming = Mockito.spy(config);
        // Allow one periodic scan, then stop the unbounded loop.
        RuntimeException stop = new RuntimeException("stop after two scans");
        Mockito.when(streaming.getIncrementScanInterval()).thenReturn(1L).thenThrow(stop);
        try (IcebergStreamSplitEnumerator enumerator =
                new IcebergStreamSplitEnumerator(
                        context,
                        streaming,
                        Map.of(PATH, source),
                        Map.of(PATH, Pair.of(SCHEMA, SCHEMA)))) {
            seed(enumerator, "0.parquet");
            failingReader = 0;
            Assertions.assertSame(
                    stop, Assertions.assertThrows(RuntimeException.class, enumerator::run));
            Assertions.assertEquals(List.of("0:0.parquet"), events);
            Assertions.assertTrue(enumerator.snapshotState(1L).getPendingSplits().isEmpty());
        }
    }
}
