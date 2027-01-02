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

import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceRecordEmitter;

import org.apache.kafka.connect.errors.ConnectException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.pipeline.txmetadata.TransactionContext;
import io.debezium.relational.TableId;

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

    private static final String TRANSACTION_ID = "file=mysql-bin.000003,pos=6698";
    private static final String ORDERS_COUNT = "transaction_data_collection_order_st.orders";
    private static final String USERS_COUNT = "transaction_data_collection_order_st.users";

    /**
     * A streamed transaction offset as Debezium builds it, saved the way the CDC emitter saves
     * every offset (all values as strings, the format of existing savepoints) and restored again.
     */
    @Test
    public void testSavedOffsetWithTransactionMetadataIsLoadedByDebezium() {
        MySqlOffsetContext streaming = load(new BinlogOffset(savedOffset()));
        TransactionContext running = streaming.getTransactionContext();
        running.beginTransaction(TRANSACTION_ID);
        for (int i = 0; i < 3; i++) {
            running.event(TableId.parse("st.orders"));
        }
        for (int i = 0; i < 2; i++) {
            running.event(TableId.parse("st.users"));
        }
        Map<String, ?> debeziumOffset = streaming.getOffset();
        BinlogOffset saved = saveLikeTheEmitter(debeziumOffset);
        Assertions.assertEquals("3", saved.getOffset().get(ORDERS_COUNT));

        // The saved map as is (what the loader got before the fix) fails in Debezium.
        Assertions.assertThrows(ClassCastException.class, () -> loader().load(saved.getOffset()));

        Map<String, Object> restored = saved.toDebeziumOffset();
        Assertions.assertInstanceOf(Long.class, restored.get(ORDERS_COUNT));
        Assertions.assertInstanceOf(Long.class, restored.get(USERS_COUNT));
        for (Map.Entry<String, String> entry : saved.getOffset().entrySet()) {
            if (!entry.getKey().startsWith("transaction_data_collection_order_")) {
                Assertions.assertSame(entry.getValue(), restored.get(entry.getKey()));
            }
        }

        MySqlOffsetContext context = loader().load(restored);
        TransactionContext transaction = context.getTransactionContext();
        Assertions.assertEquals(TRANSACTION_ID, transaction.getTransactionId());
        Assertions.assertEquals(5L, transaction.getTotalEventCount());
        Assertions.assertEquals(3L, transaction.getPerTableEventCount().get("st.orders"));
        Assertions.assertEquals(2L, transaction.getPerTableEventCount().get("st.users"));
        Assertions.assertEquals(debeziumOffset, context.getOffset());
        Assertions.assertEquals(
                "3", saved.getOffset().get(ORDERS_COUNT), "the saved offset must stay unchanged");
    }

    /** Offsets saved with transaction metadata disabled, or before any transaction, still load. */
    @Test
    public void testSavedOffsetWithoutTransactionMetadataIsLoadedByDebezium() {
        Map<String, ?> debeziumOffset = load(new BinlogOffset(savedOffset())).getOffset();
        BinlogOffset saved = saveLikeTheEmitter(debeziumOffset);
        Assertions.assertEquals(saved.getOffset(), saved.toDebeziumOffset());
        Assertions.assertEquals(
                debeziumOffset, loader().load(saved.toDebeziumOffset()).getOffset());

        Map<String, String> noTransaction = savedOffset();
        noTransaction.put("transaction_id", null);
        TransactionContext transaction =
                load(new BinlogOffset(noTransaction)).getTransactionContext();
        Assertions.assertFalse(transaction.isTransactionInProgress());
        Assertions.assertEquals(0L, transaction.getTotalEventCount());
    }

    @Test
    public void testInvalidTransactionCountNamesTheOffsetKey() {
        Map<String, String> saved = savedOffset();
        saved.put("transaction_id", TRANSACTION_ID);
        saved.put(ORDERS_COUNT, "three");
        BinlogOffset offset = new BinlogOffset(saved);

        ConnectException e =
                Assertions.assertThrows(ConnectException.class, offset::toDebeziumOffset);
        Assertions.assertTrue(e.getMessage().contains(ORDERS_COUNT), e.getMessage());
        Assertions.assertEquals("three", offset.getOffset().get(ORDERS_COUNT));
    }

    private static Map<String, String> savedOffset() {
        return new HashMap<>(
                new BinlogOffset("mysql-bin.000003", 6698L, 6L, 1L, 1797775412L, null, 1)
                        .getOffset());
    }

    private static BinlogOffset saveLikeTheEmitter(Map<String, ?> debeziumOffset) {
        OffsetFactory offsetFactory = Mockito.mock(OffsetFactory.class);
        Mockito.when(offsetFactory.specific(ArgumentMatchers.<Map<String, String>>any()))
                .thenAnswer(invocation -> new BinlogOffset(invocation.getArgument(0)));
        IncrementalSourceRecordEmitter<Object> emitter =
                new IncrementalSourceRecordEmitter<>(
                        null,
                        offsetFactory,
                        Mockito.mock(SourceReader.Context.class, Mockito.RETURNS_DEEP_STUBS));
        return (BinlogOffset) emitter.getOffsetPosition(debeziumOffset);
    }

    private static MySqlOffsetContext.Loader loader() {
        return new MySqlOffsetContext.Loader(
                new MySqlConnectorConfig(
                        Configuration.create().with("database.server.name", "mysql").build()));
    }

    private static MySqlOffsetContext load(BinlogOffset offset) {
        return loader().load(offset.toDebeziumOffset());
    }
}
