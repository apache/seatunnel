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

package org.apache.seatunnel.connectors.seatunnel.cdc.oracle.source.offset;

import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceRecordEmitter;

import org.apache.kafka.connect.errors.ConnectException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleOffsetContext;
import io.debezium.connector.oracle.logminer.LogMinerOracleOffsetContextLoader;
import io.debezium.pipeline.txmetadata.TransactionContext;
import io.debezium.relational.TableId;

import java.util.HashMap;
import java.util.Map;

class RedoLogOffsetTest {

    @Test
    void testNoStoppingOffsetIsNeverStop() {
        Assertions.assertTrue(RedoLogOffset.NO_STOPPING_OFFSET.isNeverStop());
        Assertions.assertFalse(RedoLogOffset.INITIAL_OFFSET.isNeverStop());
    }

    private static final String TRANSACTION_ID = "0a001c00f5040000";
    private static final String ORDERS_COUNT =
            "transaction_data_collection_order_ORCLCDB.DEBEZIUM.ORDERS";

    /**
     * A streamed transaction offset as Debezium builds it, saved the way the CDC emitter saves
     * every offset (all values as strings, the format of existing savepoints) and restored again.
     */
    @Test
    void testSavedOffsetWithTransactionMetadataIsLoadedByDebezium() {
        OracleOffsetContext streaming = load(new RedoLogOffset(100L));
        TransactionContext running = streaming.getTransactionContext();
        running.beginTransaction(TRANSACTION_ID);
        for (int i = 0; i < 3; i++) {
            running.event(TableId.parse("ORCLCDB.DEBEZIUM.ORDERS"));
        }
        Map<String, ?> debeziumOffset = streaming.getOffset();
        RedoLogOffset saved = saveLikeTheEmitter(debeziumOffset);
        Assertions.assertEquals("3", saved.getOffset().get(ORDERS_COUNT));

        // The saved map as is (what the loader got before the fix) fails in Debezium.
        Assertions.assertThrows(ClassCastException.class, () -> loader().load(saved.getOffset()));

        Map<String, Object> restored = saved.toDebeziumOffset();
        Assertions.assertInstanceOf(Long.class, restored.get(ORDERS_COUNT));
        for (Map.Entry<String, String> entry : saved.getOffset().entrySet()) {
            if (!entry.getKey().startsWith("transaction_data_collection_order_")) {
                Assertions.assertSame(entry.getValue(), restored.get(entry.getKey()));
            }
        }

        OracleOffsetContext context = loader().load(restored);
        TransactionContext transaction = context.getTransactionContext();
        Assertions.assertEquals(TRANSACTION_ID, transaction.getTransactionId());
        Assertions.assertEquals(3L, transaction.getTotalEventCount());
        Assertions.assertEquals(
                3L, transaction.getPerTableEventCount().get("ORCLCDB.DEBEZIUM.ORDERS"));
        Assertions.assertEquals("100", context.getScn().toString());
        Assertions.assertEquals(debeziumOffset, context.getOffset());
        Assertions.assertEquals(
                "3", saved.getOffset().get(ORDERS_COUNT), "the saved offset must stay unchanged");
    }

    /** Offsets saved with transaction metadata disabled, or before any transaction, still load. */
    @Test
    void testSavedOffsetWithoutTransactionMetadataIsLoadedByDebezium() {
        Map<String, ?> debeziumOffset = load(new RedoLogOffset(100L)).getOffset();
        RedoLogOffset saved = saveLikeTheEmitter(debeziumOffset);
        Assertions.assertEquals(saved.getOffset(), saved.toDebeziumOffset());
        OracleOffsetContext context = loader().load(saved.toDebeziumOffset());
        Assertions.assertEquals(debeziumOffset, context.getOffset());
        Assertions.assertFalse(context.getTransactionContext().isTransactionInProgress());
        Assertions.assertEquals(0L, context.getTransactionContext().getTotalEventCount());
    }

    @Test
    void testInvalidTransactionCountNamesTheOffsetKey() {
        Map<String, String> saved = new HashMap<>(new RedoLogOffset(100L).getOffset());
        saved.put("transaction_id", TRANSACTION_ID);
        saved.put(ORDERS_COUNT, "three");
        RedoLogOffset offset = new RedoLogOffset(saved);

        ConnectException e =
                Assertions.assertThrows(ConnectException.class, offset::toDebeziumOffset);
        Assertions.assertTrue(e.getMessage().contains(ORDERS_COUNT), e.getMessage());
        Assertions.assertEquals("three", offset.getOffset().get(ORDERS_COUNT));
    }

    private static RedoLogOffset saveLikeTheEmitter(Map<String, ?> debeziumOffset) {
        OffsetFactory offsetFactory = Mockito.mock(OffsetFactory.class);
        Mockito.when(offsetFactory.specific(ArgumentMatchers.<Map<String, String>>any()))
                .thenAnswer(
                        invocation ->
                                new RedoLogOffset(invocation.<Map<String, String>>getArgument(0)));
        IncrementalSourceRecordEmitter<Object> emitter =
                new IncrementalSourceRecordEmitter<>(
                        null,
                        offsetFactory,
                        Mockito.mock(SourceReader.Context.class, Mockito.RETURNS_DEEP_STUBS));
        return (RedoLogOffset) emitter.getOffsetPosition(debeziumOffset);
    }

    private static LogMinerOracleOffsetContextLoader loader() {
        return new LogMinerOracleOffsetContextLoader(
                new OracleConnectorConfig(
                        Configuration.create()
                                .with("database.server.name", "oracle")
                                .with("database.dbname", "ORCLCDB")
                                .build()));
    }

    private static OracleOffsetContext load(RedoLogOffset offset) {
        return loader().load(offset.toDebeziumOffset());
    }
}
