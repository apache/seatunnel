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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.pipeline.txmetadata.TransactionContext;

import java.util.HashMap;
import java.util.Map;

public class BinlogOffsetTest {

    private static final String GTID_SET_A = "036d85a9-64e5-11e6-9b48-42010af0000c:1-100";
    private static final String GTID_SET_B = "036d85a9-64e5-11e6-9b48-42010af0000c:1-200";

    @Test
    public void testCompareToWithEqualGtidSetConsidersRestartSkipRows() {
        BinlogOffset lower = new BinlogOffset("mysql-bin.000001", 4L, 1L, 5L, 0L, GTID_SET_A, 1);
        BinlogOffset higher = new BinlogOffset("mysql-bin.000001", 4L, 1L, 9L, 0L, GTID_SET_A, 1);

        Assertions.assertTrue(
                lower.compareTo(higher) < 0,
                "offset with smaller restartSkipRows must be ordered before a larger one "
                        + "when the GTID set and restartSkipEvents are equal");
        Assertions.assertTrue(higher.compareTo(lower) > 0);
        Assertions.assertEquals(0, lower.compareTo(lower));
    }

    @Test
    public void testCompareToWithEqualGtidSetPrefersRestartSkipEvents() {
        BinlogOffset earlierEvent =
                new BinlogOffset("mysql-bin.000001", 4L, 1L, 9L, 0L, GTID_SET_A, 1);
        BinlogOffset laterEvent =
                new BinlogOffset("mysql-bin.000001", 4L, 2L, 0L, 0L, GTID_SET_A, 1);

        Assertions.assertTrue(
                earlierEvent.compareTo(laterEvent) < 0,
                "restartSkipEvents must take precedence over restartSkipRows");
    }

    @Test
    public void testCompareToWithEqualGtidSetAndEqualProgress() {
        BinlogOffset a = new BinlogOffset("mysql-bin.000001", 4L, 1L, 5L, 0L, GTID_SET_A, 1);
        BinlogOffset b = new BinlogOffset("mysql-bin.000001", 4L, 1L, 5L, 0L, GTID_SET_A, 1);

        Assertions.assertEquals(0, a.compareTo(b));
    }

    @Test
    public void testCompareToWithGtidSubsetAndSuperset() {
        BinlogOffset subset = new BinlogOffset("mysql-bin.000001", 4L, 0L, 0L, 0L, GTID_SET_A, 1);
        BinlogOffset superset = new BinlogOffset("mysql-bin.000001", 4L, 0L, 0L, 0L, GTID_SET_B, 1);

        Assertions.assertTrue(subset.compareTo(superset) < 0);
        Assertions.assertTrue(superset.compareTo(subset) > 0);
    }

    @Test
    public void testCompareToWithoutGtidFallsBackToEventsAndRows() {
        BinlogOffset lowerRow = new BinlogOffset("mysql-bin.000001", 4L, 1L, 3L, 0L, null, 1);
        BinlogOffset higherRow = new BinlogOffset("mysql-bin.000001", 4L, 1L, 7L, 0L, null, 1);

        Assertions.assertTrue(lowerRow.compareTo(higherRow) < 0);
        Assertions.assertTrue(higherRow.compareTo(lowerRow) > 0);
    }

    @Test
    public void testNoStoppingOffsetIsAlwaysMaximum() {
        BinlogOffset regular = new BinlogOffset("mysql-bin.000001", 4L, 1L, 5L, 0L, GTID_SET_A, 1);

        Assertions.assertTrue(BinlogOffset.NO_STOPPING_OFFSET.compareTo(regular) > 0);
        Assertions.assertTrue(regular.compareTo(BinlogOffset.NO_STOPPING_OFFSET) < 0);
        Assertions.assertEquals(
                0, BinlogOffset.NO_STOPPING_OFFSET.compareTo(BinlogOffset.NO_STOPPING_OFFSET));
    }

    @Test
    public void testCompareToWithThisHasGtidAndThatDoesNotFallsBackToFilename() {
        BinlogOffset thisWithGtid =
                new BinlogOffset("mysql-bin.000002", 4L, 1L, 5L, 0L, GTID_SET_A, 1);
        BinlogOffset thatWithoutGtid =
                new BinlogOffset("mysql-bin.000001", 999L, 1L, 5L, 0L, null, 1);

        Assertions.assertTrue(
                thisWithGtid.compareTo(thatWithoutGtid) > 0,
                "when this has a GTID but that does not, comparison must fall back to "
                        + "binlog filename ordering");
        Assertions.assertTrue(thatWithoutGtid.compareTo(thisWithGtid) < 0);
    }

    @Test
    public void testCompareToWithThisHasGtidAndThatDoesNotSameFileUsesPosition() {
        BinlogOffset thisWithGtid =
                new BinlogOffset("mysql-bin.000001", 100L, 1L, 5L, 0L, GTID_SET_A, 1);
        BinlogOffset thatWithoutGtid =
                new BinlogOffset("mysql-bin.000001", 50L, 1L, 5L, 0L, null, 1);

        Assertions.assertTrue(
                thisWithGtid.compareTo(thatWithoutGtid) > 0,
                "same binlog file must be ordered by position when GTIDs are mixed");
        Assertions.assertTrue(thatWithoutGtid.compareTo(thisWithGtid) < 0);
    }

    @Test
    public void testIsNeverStop() {
        Assertions.assertTrue(
                BinlogOffset.NO_STOPPING_OFFSET.isNeverStop(),
                "the unbounded sentinel must report itself as never-stop");
        BinlogOffset regular = new BinlogOffset("mysql-bin.000001", 4L, 1L, 5L, 0L, GTID_SET_A, 1);
        Assertions.assertFalse(regular.isNeverStop());
    }

    @Test
    public void testSavedOffsetWithTransactionMetadataIsLoadedByDebezium() {
        Map<String, String> saved = savedOffset();
        saved.put("transaction_id", "file=mysql-bin.000003,pos=6698");
        saved.put("transaction_data_collection_order_st.orders", "3");
        saved.put("transaction_data_collection_order_st.users", "2");
        BinlogOffset offset = new BinlogOffset(saved);

        MySqlOffsetContext context = load(offset);

        TransactionContext transaction = context.getTransactionContext();
        Assertions.assertEquals("file=mysql-bin.000003,pos=6698", transaction.getTransactionId());
        Assertions.assertEquals(5L, transaction.getTotalEventCount());
        Assertions.assertEquals(3L, transaction.getPerTableEventCount().get("st.orders"));
        Assertions.assertEquals(2L, transaction.getPerTableEventCount().get("st.users"));
        Assertions.assertEquals("mysql-bin.000003", context.getSource().binlogFilename());
        Assertions.assertEquals(
                "3",
                offset.getOffset().get("transaction_data_collection_order_st.orders"),
                "the saved offset must stay unchanged");
    }

    @Test
    public void testSavedOffsetWithoutTransactionIsLoadedByDebezium() {
        Map<String, String> saved = savedOffset();
        Assertions.assertEquals(saved, new BinlogOffset(saved).toDebeziumOffset());

        saved.put("transaction_id", null);
        TransactionContext transaction = load(new BinlogOffset(saved)).getTransactionContext();

        Assertions.assertFalse(transaction.isTransactionInProgress());
        Assertions.assertEquals(0L, transaction.getTotalEventCount());
    }

    private static Map<String, String> savedOffset() {
        return new HashMap<>(
                new BinlogOffset("mysql-bin.000003", 6698L, 6L, 1L, 1797775412L, null, 1)
                        .getOffset());
    }

    private static MySqlOffsetContext load(BinlogOffset offset) {
        MySqlConnectorConfig config =
                new MySqlConnectorConfig(
                        Configuration.create().with("database.server.name", "mysql").build());
        return new MySqlOffsetContext.Loader(config).load(offset.toDebeziumOffset());
    }
}
