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

package org.apache.seatunnel.connectors.seatunnel.bigtable.sink;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.bigtable.client.BigtableClient;
import org.apache.seatunnel.connectors.seatunnel.bigtable.client.BigtableClient.RowKeyMutation;
import org.apache.seatunnel.connectors.seatunnel.bigtable.config.BigtableParameters;
import org.apache.seatunnel.connectors.seatunnel.bigtable.config.BigtableSinkOptions;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import com.google.protobuf.ByteString;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class BigtableSinkWriterTest {

    private BigtableClient mockClient;
    private SeaTunnelRowType rowType;
    private BigtableParameters parameters;

    @BeforeEach
    void setUp() {
        mockClient = Mockito.mock(BigtableClient.class);

        rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "age"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.STRING_TYPE, BasicType.STRING_TYPE, BasicType.INT_TYPE
                        });

        Map<String, String> familyMap = new HashMap<>();
        familyMap.put("all_columns", "cf");

        parameters =
                BigtableParameters.builder()
                        .projectId("test-project")
                        .instanceId("test-instance")
                        .table("test-table")
                        .rowkeyColumns(Arrays.asList("id"))
                        .columnFamily(familyMap)
                        .batchMutationSize(10)
                        .nullMode(BigtableSinkOptions.NullMode.SKIP)
                        .build();
    }

    @Test
    void testWriteFlushesOnBatchSize() throws IOException {
        List<Integer> rowkeyIndexes = Arrays.asList(0);
        BigtableSinkWriter writer =
                new BigtableSinkWriter(rowType, parameters, rowkeyIndexes, -1, mockClient);

        // Write batchMutationSize rows to trigger a flush
        for (int i = 0; i < parameters.getBatchMutationSize(); i++) {
            SeaTunnelRow row = new SeaTunnelRow(3);
            row.setField(0, "key-" + i);
            row.setField(1, "name-" + i);
            row.setField(2, i);
            writer.write(row);
        }

        verify(mockClient, times(1)).bulkMutate(anyList());
    }

    @Test
    void testCloseFlushesRemainingRows() throws IOException {
        List<Integer> rowkeyIndexes = Arrays.asList(0);
        BigtableSinkWriter writer =
                new BigtableSinkWriter(rowType, parameters, rowkeyIndexes, -1, mockClient);

        // Write fewer rows than batch size
        SeaTunnelRow row = new SeaTunnelRow(3);
        row.setField(0, "key-1");
        row.setField(1, "alice");
        row.setField(2, 30);
        writer.write(row);

        // No flush yet
        verify(mockClient, times(0)).bulkMutate(anyList());

        // Close should flush
        writer.close();
        verify(mockClient, times(1)).bulkMutate(anyList());
        verify(mockClient, times(1)).close();
    }

    @Test
    void testNullFieldSkipped() throws IOException {
        List<Integer> rowkeyIndexes = Arrays.asList(0);
        BigtableSinkWriter writer =
                new BigtableSinkWriter(rowType, parameters, rowkeyIndexes, -1, mockClient);

        SeaTunnelRow row = new SeaTunnelRow(3);
        row.setField(0, "key-null");
        row.setField(1, null); // should be skipped
        row.setField(2, 25);
        writer.write(row);
        writer.close();

        // Verify a mutation was still produced (null field just omitted)
        verify(mockClient, times(1)).bulkMutate(anyList());
    }

    @Test
    void testColumnMetadataResolvedOnceAndAppliedPerRow() throws Exception {
        CountingFamilyMap familyMap = new CountingFamilyMap();
        familyMap.put("all_columns", "cf");
        familyMap.put("name", "cf_name");
        BigtableParameters sinkParameters =
                BigtableParameters.builder()
                        .projectId("test-project")
                        .instanceId("test-instance")
                        .table("test-table")
                        .rowkeyColumns(Arrays.asList("id"))
                        .columnFamily(familyMap)
                        .batchMutationSize(2)
                        .nullMode(BigtableSinkOptions.NullMode.SKIP)
                        .build();
        SeaTunnelRowType sinkRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "age", "updated_at"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.INT_TYPE,
                            BasicType.LONG_TYPE
                        });
        BigtableSinkWriter writer =
                new BigtableSinkWriter(
                        sinkRowType, sinkParameters, Collections.singletonList(0), 3, mockClient);
        int lookupsAfterConstruction = familyMap.lookups;
        assertEquals(
                2,
                lookupsAfterConstruction,
                "each payload column resolves its family exactly once when the writer is created");

        writer.write(row(sinkRowType, "k1", "alice", 30, 1_700_000_000_000_000L));
        writer.write(row(sinkRowType, "k2", "bob", null, 1_700_000_000_000_001L));

        assertEquals(
                lookupsAfterConstruction,
                familyMap.lookups,
                "writing records must not resolve the family mapping again");

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<RowKeyMutation>> captor = ArgumentCaptor.forClass(List.class);
        verify(mockClient, times(1)).bulkMutate(captor.capture());
        List<RowKeyMutation> mutations = captor.getValue();
        assertEquals(2, mutations.size());

        RowKeyMutation first = mutations.get(0);
        assertEquals(ByteString.copyFromUtf8("k1"), first.getRowKey());
        Map<String, com.google.bigtable.v2.Mutation.SetCell> firstCells = cellsByQualifier(first);
        assertEquals(2, firstCells.size(), "the row-key and version columns are not written");
        assertEquals("cf_name", firstCells.get("name").getFamilyName());
        assertEquals("name", firstCells.get("name").getColumnQualifier().toStringUtf8());
        assertEquals("alice", firstCells.get("name").getValue().toStringUtf8());
        assertEquals(1_700_000_000_000_000L, firstCells.get("name").getTimestampMicros());
        assertEquals("cf", firstCells.get("age").getFamilyName());
        assertEquals("age", firstCells.get("age").getColumnQualifier().toStringUtf8());
        assertEquals(1_700_000_000_000_000L, firstCells.get("age").getTimestampMicros());
        assertArrayEquals(new byte[] {0, 0, 0, 30}, firstCells.get("age").getValue().toByteArray());

        RowKeyMutation second = mutations.get(1);
        Map<String, com.google.bigtable.v2.Mutation.SetCell> secondCells = cellsByQualifier(second);
        assertEquals(1, secondCells.size(), "a null field is skipped");
        assertNull(secondCells.get("age"));
        // Both records carry the same qualifier value; the family-lookup counter above proves the
        // metadata is resolved once, so no object identity between two protocol messages is needed.
        assertEquals(
                firstCells.get("name").getColumnQualifier(),
                secondCells.get("name").getColumnQualifier(),
                "every record writes the payload column under the same qualifier");
        assertEquals("bob", secondCells.get("name").getValue().toStringUtf8());
        assertEquals(1_700_000_000_000_001L, secondCells.get("name").getTimestampMicros());
    }

    private static SeaTunnelRow row(
            SeaTunnelRowType rowType, String id, String name, Integer age, long updatedAt) {
        SeaTunnelRow row = new SeaTunnelRow(rowType.getTotalFields());
        row.setField(0, id);
        row.setField(1, name);
        row.setField(2, age);
        row.setField(3, updatedAt);
        return row;
    }

    /**
     * Decodes the mutation the writer handed to the client through the SDK's public conversion, so
     * the assertions stay on the documented mutation representation instead of the SDK's private
     * storage.
     */
    private static Map<String, com.google.bigtable.v2.Mutation.SetCell> cellsByQualifier(
            RowKeyMutation rowKeyMutation) {
        Map<String, com.google.bigtable.v2.Mutation.SetCell> cells = new HashMap<>();
        for (com.google.bigtable.v2.Mutation entry :
                RowMutationEntry.createFromMutationUnsafe(
                                rowKeyMutation.getRowKey(), rowKeyMutation.getMutation())
                        .toProto()
                        .getMutationsList()) {
            com.google.bigtable.v2.Mutation.SetCell cell = entry.getSetCell();
            cells.put(cell.getColumnQualifier().toStringUtf8(), cell);
        }
        return cells;
    }

    /** Counts family lookups so the test can assert that a writer resolves them only once. */
    private static final class CountingFamilyMap extends HashMap<String, String> {

        private int lookups;

        @Override
        public String getOrDefault(Object key, String defaultValue) {
            lookups++;
            return super.getOrDefault(key, defaultValue);
        }
    }
}
