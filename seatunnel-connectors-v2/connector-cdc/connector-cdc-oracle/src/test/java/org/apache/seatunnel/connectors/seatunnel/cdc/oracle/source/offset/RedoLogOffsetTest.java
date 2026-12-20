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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleOffsetContext;
import io.debezium.connector.oracle.logminer.LogMinerOracleOffsetContextLoader;
import io.debezium.pipeline.txmetadata.TransactionContext;

import java.util.HashMap;
import java.util.Map;

class RedoLogOffsetTest {

    @Test
    void testNoStoppingOffsetIsNeverStop() {
        Assertions.assertTrue(RedoLogOffset.NO_STOPPING_OFFSET.isNeverStop());
        Assertions.assertFalse(RedoLogOffset.INITIAL_OFFSET.isNeverStop());
    }

    @Test
    void testSavedOffsetWithTransactionMetadataIsLoadedByDebezium() {
        Map<String, String> saved = new HashMap<>(new RedoLogOffset(100L).getOffset());
        saved.put("transaction_id", "0a001c00f5040000");
        saved.put("transaction_data_collection_order_ORCLCDB.DEBEZIUM.ORDERS", "3");

        OracleConnectorConfig config =
                new OracleConnectorConfig(
                        Configuration.create()
                                .with("database.server.name", "oracle")
                                .with("database.dbname", "ORCLCDB")
                                .build());
        OracleOffsetContext context =
                new LogMinerOracleOffsetContextLoader(config)
                        .load(new RedoLogOffset(saved).toDebeziumOffset());

        TransactionContext transaction = context.getTransactionContext();
        Assertions.assertEquals("0a001c00f5040000", transaction.getTransactionId());
        Assertions.assertEquals(3L, transaction.getTotalEventCount());
        Assertions.assertEquals("100", context.getScn().toString());
    }
}
