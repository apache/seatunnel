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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.split.state;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.relational.TableId;

import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class MySqlIncrementalSplitStateTest {

    private static final String GTID_SET = "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-10";

    /**
     * Authentic Java-serialized IncrementalSplit written BEFORE emittedBoundaryTables and
     * pendingTableStartupTimestamps existed (captured from commit a0ecc796).
     */
    private static final String LEGACY_INCREMENTAL_SPLIT_B64 =
            "rO0ABXNyAEZvcmcuYXBhY2hlLnNlYXR1bm5lbC5jb25uZWN0b3JzLmNkYy5iYXNlLnNvdXJjZS5zcGxpdC5JbmNyZW1lbnRhbFNwbGl0AAAAAAAAAAECAAhMABJjaGVja3BvaW50RGF0YVR5cGV0ADdMb3JnL2FwYWNoZS9zZWF0dW5uZWwvYXBpL3RhYmxlL3R5cGUvU2VhVHVubmVsRGF0YVR5cGU7TAAQY2hlY2twb2ludFRhYmxlc3QAEExqYXZhL3V0aWwvTGlzdDtMABtjb21wbGV0ZWRTbmFwc2hvdFNwbGl0SW5mb3NxAH4AAkwAE2hpc3RvcnlUYWJsZUNoYW5nZXN0AA9MamF2YS91dGlsL01hcDtMAA1zdGFydHVwT2Zmc2V0dAA/TG9yZy9hcGFjaGUvc2VhdHVubmVsL2Nvbm5lY3RvcnMvY2RjL2Jhc2Uvc291cmNlL29mZnNldC9PZmZzZXQ7TAAKc3RvcE9mZnNldHEAfgAETAAIdGFibGVJZHNxAH4AAkwAE3RhYmxlU3RhcnR1cE9mZnNldHNxAH4AA3hyAEVvcmcuYXBhY2hlLnNlYXR1bm5lbC5jb25uZWN0b3JzLmNkYy5iYXNlLnNvdXJjZS5zcGxpdC5Tb3VyY2VTcGxpdEJhc2VlRZtwzrSAjQIAAUwAB3NwbGl0SWR0ABJMamF2YS9sYW5nL1N0cmluZzt4cHQAE2luY3JlbWVudGFsLXNwbGl0LTBwc3IAH2phdmEudXRpbC5Db2xsZWN0aW9ucyRFbXB0eUxpc3R6uBe0PKee3gIAAHhwcQB+AApzcgAeamF2YS51dGlsLkNvbGxlY3Rpb25zJEVtcHR5TWFwWTYUhVrc59ACAAB4cHNyAE5vcmcuYXBhY2hlLnNlYXR1bm5lbC5jb25uZWN0b3JzLnNlYXR1bm5lbC5jZGMubXlzcWwuc291cmNlLm9mZnNldC5CaW5sb2dPZmZzZXQAAAAAAAAAAQIAAHhyAD1vcmcuYXBhY2hlLnNlYXR1bm5lbC5jb25uZWN0b3JzLmNkYy5iYXNlLnNvdXJjZS5vZmZzZXQuT2Zmc2V0AAAAAAAAAAECAAFMAAZvZmZzZXRxAH4AA3hwc3IAEWphdmEudXRpbC5IYXNoTWFwBQfawcMWYNEDAAJGAApsb2FkRmFjdG9ySQAJdGhyZXNob2xkeHA/QAAAAAAADHcIAAAAEAAAAAV0AAZ0c19zZWN0AAEwdAAEZmlsZXQAEG15c3FsLWJpbi4wMDAwMjB0AANwb3N0AAMxMDB0AANyb3d0AAEwdAAFZXZlbnR0AAEweHNxAH4ADXNxAH4AED9AAAAAAAAMdwgAAAAQAAAABXEAfgASdAABMHEAfgAUdAAAcQB+ABZ0ABQtOTIyMzM3MjAzNjg1NDc3NTgwOHEAfgAYdAABMHEAfgAadAABMHhzcgAaamF2YS51dGlsLkFycmF5cyRBcnJheUxpc3TZpDy+zYgG0gIAAVsAAWF0ABNbTGphdmEvbGFuZy9PYmplY3Q7eHB1cgAhW0xpby5kZWJleml1bS5yZWxhdGlvbmFsLlRhYmxlSWQ7JrPUqU27/BMCAAB4cAAAAAJzcgAeaW8uZGViZXppdW0ucmVsYXRpb25hbC5UYWJsZUlkAAAAAAAAAAECAARMAAtjYXRhbG9nTmFtZXEAfgAGTAACaWRxAH4ABkwACnNjaGVtYU5hbWVxAH4ABkwACXRhYmxlTmFtZXEAfgAGeHB0AAR0ZXN0dAAMdGVzdC50YWJsZV9hcHQAB3RhYmxlX2FzcQB+ACh0AAR0ZXN0dAAMdGVzdC50YWJsZV9icHQAB3RhYmxlX2JzcgAiamF2YS51dGlsLkNvbGxlY3Rpb25zJFNpbmdsZXRvbk1hcJ8jCZFxf2uRAgACTAABa3QAEkxqYXZhL2xhbmcvT2JqZWN0O0wAAXZxAH4AMnhwcQB+AClzcQB+AA1zcQB+ABA/QAAAAAAADHcIAAAAEAAAAAVxAH4AEnQAATBxAH4AFHEAfgAVcQB+ABZ0AAM0MDBxAH4AGHQAATBxAH4AGnQAATB4";

    @Test
    public void testToSourceSplitPreservesGtidAndSkipStartupOffset() {
        BinlogOffset startupOffset = gtidOffset(3L, 10L);
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split",
                        Collections.singletonList(new TableId("test_db", null, "test_table")),
                        startupOffset,
                        null,
                        Collections.emptyList(),
                        null,
                        Collections.emptyMap());

        IncrementalSplit restoredSplit = new IncrementalSplitState(split).toSourceSplit();

        Assertions.assertEquals(startupOffset, restoredSplit.getStartupOffset());
        Assertions.assertEquals(
                GTID_SET,
                restoredSplit.getStartupOffset().getOffset().get(BinlogOffset.GTID_SET_KEY));
        Assertions.assertEquals(
                "3",
                restoredSplit
                        .getStartupOffset()
                        .getOffset()
                        .get(BinlogOffset.EVENTS_TO_SKIP_OFFSET_KEY));
        Assertions.assertEquals(
                "10",
                restoredSplit
                        .getStartupOffset()
                        .getOffset()
                        .get(BinlogOffset.ROWS_TO_SKIP_OFFSET_KEY));
    }

    @Test
    public void testRecordEmittedDataPreservesFullGtidAndSkipCoordinates() {
        TableId table = new TableId("test_db", null, "test_table");
        BinlogOffset emittedOffset = gtidOffset(3L, 10L);
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split",
                        Collections.singletonList(table),
                        BinlogOffset.INITIAL_OFFSET,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList());
        IncrementalSplitState splitState = new IncrementalSplitState(split);
        String txId = "3E11FA47-71CA-11E1-9E33-C80AA9429562:11";
        splitState.recordEmittedData(table, emittedOffset, txId, 1_716_076_800_000L);

        IncrementalSplit checkpointSplit = splitState.toSourceSplit();
        Assertions.assertEquals(emittedOffset, checkpointSplit.getStartupOffset());
        Assertions.assertEquals(
                Collections.singleton(table), checkpointSplit.getEmittedBoundaryTables());
        Assertions.assertEquals(
                Collections.singletonMap(table, txId),
                checkpointSplit.getEmittedBoundaryTransactionIds());
        Assertions.assertEquals(
                "3",
                checkpointSplit
                        .getStartupOffset()
                        .getOffset()
                        .get(BinlogOffset.EVENTS_TO_SKIP_OFFSET_KEY));
        Assertions.assertEquals(
                "10",
                checkpointSplit
                        .getStartupOffset()
                        .getOffset()
                        .get(BinlogOffset.ROWS_TO_SKIP_OFFSET_KEY));
    }

    @Test
    public void testLegacyPreChangeCheckpointDeserializesWithDefaultEmptyMetadata()
            throws Exception {
        byte[] legacyBytes = Base64.getDecoder().decode(LEGACY_INCREMENTAL_SPLIT_B64);
        DefaultSerializer<IncrementalSplit> serializer = new DefaultSerializer<>();
        IncrementalSplit restored = serializer.deserialize(legacyBytes);

        TableId tableA = TableId.parse("test.table_a");
        TableId tableB = TableId.parse("test.table_b");
        Assertions.assertEquals("incremental-split-0", restored.splitId());
        Assertions.assertEquals(Arrays.asList(tableA, tableB), restored.getTableIds());
        Assertions.assertEquals(
                new BinlogOffset("mysql-bin.000020", 100L), restored.getStartupOffset());
        Assertions.assertEquals(
                Collections.singletonMap(tableA, new BinlogOffset("mysql-bin.000020", 400L)),
                restored.getTableStartupOffsets());
        Assertions.assertTrue(restored.getEmittedBoundaryTables().isEmpty());
        Assertions.assertTrue(restored.getPendingTableStartupTimestamps().isEmpty());
    }

    private static BinlogOffset gtidOffset(long skipEvents, long skipRows) {
        Map<String, String> offset = new HashMap<>();
        offset.put(BinlogOffset.GTID_SET_KEY, GTID_SET);
        offset.put(BinlogOffset.EVENTS_TO_SKIP_OFFSET_KEY, String.valueOf(skipEvents));
        offset.put(BinlogOffset.ROWS_TO_SKIP_OFFSET_KEY, String.valueOf(skipRows));
        return new BinlogOffset(offset);
    }
}
