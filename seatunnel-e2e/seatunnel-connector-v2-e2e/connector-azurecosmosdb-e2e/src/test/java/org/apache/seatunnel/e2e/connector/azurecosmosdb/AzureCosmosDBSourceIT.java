/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.e2e.connector.azurecosmosdb;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.azurecosmosdb.source.AzureCosmosDBSourceReader;
import org.apache.seatunnel.connectors.seatunnel.azurecosmosdb.source.AzureCosmosDBSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.azurecosmosdb.source.AzureCosmosDBSourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.azurecosmosdb.source.AzureCosmosDBSourceState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public class AzureCosmosDBSourceIT extends AbstractAzureCosmosDBIT {

    @Test
    public void testBasicSourceRead() throws Exception {
        List<SeaTunnelRow> rows =
                readRows(BASIC_CONTAINER, "SELECT c.id, c.name, c.score FROM c", 100);
        rows.sort(Comparator.comparing(row -> String.valueOf(row.getField(0))));

        Assertions.assertEquals(2, rows.size());
        assertRow(rows.get(0), "1", "alpha", 10);
        assertRow(rows.get(1), "2", "beta", 20);
    }

    @Test
    public void testSourceQueryFilterAndProjection() throws Exception {
        List<SeaTunnelRow> rows =
                readRows(
                        FILTER_CONTAINER,
                        "SELECT c.id, c.name, c.score FROM c WHERE c.score > 10",
                        100);
        rows.sort(Comparator.comparing(row -> String.valueOf(row.getField(0))));

        Assertions.assertEquals(2, rows.size());
        assertRow(rows.get(0), "2", "high-score", 30);
        assertRow(rows.get(1), "3", "higher-score", 40);
    }

    @Test
    public void testSourcePaginationWithMaxItemCount() throws Exception {
        List<SeaTunnelRow> rows =
                readRows(PAGINATION_CONTAINER, "SELECT c.id, c.name, c.score FROM c", 1);
        rows.sort(Comparator.comparing(row -> String.valueOf(row.getField(0))));

        Assertions.assertEquals(3, rows.size());
        assertRow(rows.get(0), "1", "page-one", 10);
        assertRow(rows.get(1), "2", "page-two", 20);
        assertRow(rows.get(2), "3", "page-three", 30);
    }

    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    public void testCheckpointRestoreResumesFromContinuationTokenAfterAssignmentFailure()
            throws Exception {
        String query = "SELECT c.id, c.name, c.score FROM c";
        RecordingCollector firstCollector = new RecordingCollector();
        RecordingReaderContext firstContext = new RecordingReaderContext();
        AzureCosmosDBSourceReader firstReader =
                new AzureCosmosDBSourceReader(
                        firstContext, createConfig(PAGINATION_CONTAINER, query, 1), rowType());
        List<AzureCosmosDBSourceSplit> checkpoint;

        AzureCosmosDBSourceState enumeratorCheckpoint;
        firstReader.open();
        try (AzureCosmosDBSourceSplitEnumerator firstEnumerator =
                new AzureCosmosDBSourceSplitEnumerator(contextFor(firstReader), null)) {
            firstEnumerator.open();
            firstEnumerator.registerReader(0);
            firstEnumerator.run();
            firstReader.pollNext(firstCollector);
            enumeratorCheckpoint = firstEnumerator.snapshotState(1L);
            checkpoint = firstReader.snapshotState(1L);
        } finally {
            firstReader.close();
        }

        Assertions.assertEquals(1, firstCollector.getRows().size());
        Assertions.assertEquals(1, checkpoint.size());
        Assertions.assertNotNull(checkpoint.get(0).getContinuationToken());

        RecordingCollector restoredCollector = new RecordingCollector();
        RecordingReaderContext restoredContext = new RecordingReaderContext();
        AzureCosmosDBSourceReader restoredReader =
                new AzureCosmosDBSourceReader(
                        restoredContext, createConfig(PAGINATION_CONTAINER, query, 1), rowType());

        SourceSplitEnumerator.Context<AzureCosmosDBSourceSplit> context =
                contextFor(restoredReader);
        IllegalStateException failure =
                new IllegalStateException("Failed to deliver returned split");
        Mockito.doThrow(failure)
                .doAnswer(
                        invocation -> {
                            restoredReader.addSplits(invocation.getArgument(1));
                            return null;
                        })
                .when(context)
                .assignSplit(Mockito.eq(0), Mockito.anyList());
        restoredReader.open();
        try (AzureCosmosDBSourceSplitEnumerator enumerator =
                new AzureCosmosDBSourceSplitEnumerator(context, enumeratorCheckpoint)) {
            enumerator.open();
            enumerator.registerReader(0);
            enumerator.run();
            restoredReader.pollNext(restoredCollector);
            Assertions.assertFalse(restoredContext.isNoMoreElement());
            IllegalStateException assignmentError =
                    Assertions.assertThrows(
                            IllegalStateException.class,
                            () -> enumerator.addSplitsBack(checkpoint, 0));
            Assertions.assertSame(failure, assignmentError.getCause());
            Assertions.assertFalse(
                    assignmentError
                            .getMessage()
                            .contains(checkpoint.get(0).getContinuationToken()));
            Mockito.verify(context, Mockito.never()).signalNoMoreSplits(0);
            restoredReader.pollNext(restoredCollector);
            Assertions.assertFalse(restoredContext.isNoMoreElement());
            Assertions.assertTrue(restoredCollector.getRows().isEmpty());

            enumerator.registerReader(0);
            enumerator.run();
            Mockito.verify(context).signalNoMoreSplits(0);
            while (!restoredContext.isNoMoreElement()) {
                restoredReader.pollNext(restoredCollector);
            }
        } finally {
            restoredReader.close();
        }

        Set<String> firstReadIds = rowIds(firstCollector.getRows());
        Set<String> restoredReadIds = rowIds(restoredCollector.getRows());
        Set<String> allReadIds = new HashSet<>(firstReadIds);
        allReadIds.addAll(restoredReadIds);

        Assertions.assertEquals(2, restoredCollector.getRows().size());
        for (String firstReadId : firstReadIds) {
            Assertions.assertFalse(restoredReadIds.contains(firstReadId));
        }
        Assertions.assertEquals(Set.of("1", "2", "3"), allReadIds);
    }

    @SuppressWarnings("unchecked")
    private SourceSplitEnumerator.Context<AzureCosmosDBSourceSplit> contextFor(
            AzureCosmosDBSourceReader reader) {
        SourceSplitEnumerator.Context<AzureCosmosDBSourceSplit> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(context.currentParallelism()).thenReturn(1);
        Mockito.when(context.registeredReaders()).thenReturn(Collections.singleton(0));
        Mockito.doAnswer(
                        invocation -> {
                            reader.addSplits(invocation.getArgument(1));
                            return null;
                        })
                .when(context)
                .assignSplit(Mockito.eq(0), Mockito.anyList());
        Mockito.doAnswer(
                        invocation -> {
                            reader.handleNoMoreSplits();
                            return null;
                        })
                .when(context)
                .signalNoMoreSplits(0);
        return context;
    }

    private void assertRow(SeaTunnelRow row, String id, String name, int score) {
        Assertions.assertEquals(id, row.getField(0));
        Assertions.assertEquals(name, row.getField(1));
        Assertions.assertEquals(score, row.getField(2));
    }

    private Set<String> rowIds(List<SeaTunnelRow> rows) {
        Set<String> ids = new HashSet<>();
        for (SeaTunnelRow row : rows) {
            ids.add(String.valueOf(row.getField(0)));
        }
        return ids;
    }
}
