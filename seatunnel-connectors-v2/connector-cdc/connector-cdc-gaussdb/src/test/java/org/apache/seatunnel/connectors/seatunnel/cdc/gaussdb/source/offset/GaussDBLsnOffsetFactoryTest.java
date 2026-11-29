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

package org.apache.seatunnel.connectors.seatunnel.cdc.gaussdb.source.offset;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.PostgresConnectorConfig;
import io.debezium.connector.postgresql.PostgresOffsetContext;
import io.debezium.connector.postgresql.SourceInfo;

import java.util.HashMap;
import java.util.Map;

/**
 * Covers transaction-safe checkpoint positions and the production bridge to the native offset
 * loader. In particular, COMMIT must survive restoration as an operation string while numeric
 * values remain Long.
 */
class GaussDBLsnOffsetFactoryTest {

    // Verifies an in-transaction row LSN is replaced by the complete transaction boundary.
    @Test
    void testUseLastCompletelyProcessedLsnForCheckpoint() {
        Map<String, String> recordOffset = new HashMap<>();
        recordOffset.put(SourceInfo.LSN_KEY, "120");
        recordOffset.put(PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY, "100");

        Map<String, String> checkpointOffset =
                GaussDBLsnOffsetFactory.toCheckpointOffset(recordOffset);

        Assertions.assertEquals("100", checkpointOffset.get(SourceInfo.LSN_KEY));
        Assertions.assertEquals("120", recordOffset.get(SourceInfo.LSN_KEY));
    }

    // Verifies legacy offsets without lsn_proc retain their primary LSN.
    @Test
    void testRetainLegacyPrimaryLsn() {
        Map<String, String> recordOffset = new HashMap<>();
        recordOffset.put(SourceInfo.LSN_KEY, "90");

        Map<String, String> checkpointOffset =
                GaussDBLsnOffsetFactory.toCheckpointOffset(recordOffset);

        Assertions.assertEquals("90", checkpointOffset.get(SourceInfo.LSN_KEY));
    }

    /**
     * A heartbeat checkpoint carries COMMIT as text while LSNs and timestamps retain numeric native
     * types. This exercises the production bridge called by the mppdb task context.
     */
    @Test
    void testLoadHeartbeatCheckpointThroughNativeLoader() {
        PostgresConnectorConfig config =
                new PostgresConnectorConfig(
                        Configuration.create()
                                .with("database.server.name", "gaussdb-test")
                                .with("database.hostname", "localhost")
                                .with("database.user", "user")
                                .with("database.password", "test-password")
                                .with("database.dbname", "gaussdb")
                                .with("plugin.name", "pgoutput")
                                .build());
        Map<String, String> checkpoint = new HashMap<>();
        checkpoint.put(SourceInfo.LSN_KEY, "120");
        checkpoint.put(PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY, "120");
        checkpoint.put(PostgresOffsetContext.LAST_COMMIT_LSN_KEY, "120");
        checkpoint.put(SourceInfo.TXID_KEY, "7");
        checkpoint.put(SourceInfo.TIMESTAMP_USEC_KEY, "123456");
        checkpoint.put(PostgresOffsetContext.LAST_PROCESSED_MESSAGE_TYPE_KEY, "COMMIT");
        checkpoint.put(SourceInfo.XMIN_KEY, null);
        Map<String, String> original = new HashMap<>(checkpoint);

        PostgresOffsetContext restored =
                GaussDBLsnOffsetFactory.loadCheckpointOffset(
                        new PostgresOffsetContext.Loader(config), checkpoint);

        Assertions.assertEquals(original, checkpoint);
        Map<String, ?> nativeOffset = restored.getOffset();
        Assertions.assertEquals(
                "COMMIT", nativeOffset.get(PostgresOffsetContext.LAST_PROCESSED_MESSAGE_TYPE_KEY));
        Assertions.assertEquals(120L, nativeOffset.get(SourceInfo.LSN_KEY));
        Assertions.assertEquals(
                120L, nativeOffset.get(PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY));
        Assertions.assertEquals(120L, nativeOffset.get(PostgresOffsetContext.LAST_COMMIT_LSN_KEY));
        Assertions.assertEquals(7L, nativeOffset.get(SourceInfo.TXID_KEY));
        Assertions.assertEquals(123456L, nativeOffset.get(SourceInfo.TIMESTAMP_USEC_KEY));
        Assertions.assertFalse(nativeOffset.containsKey(SourceInfo.XMIN_KEY));

        checkpoint.put(SourceInfo.LSN_KEY, "invalid-number");
        Assertions.assertThrows(
                NumberFormatException.class,
                () ->
                        GaussDBLsnOffsetFactory.loadCheckpointOffset(
                                new PostgresOffsetContext.Loader(config), checkpoint));
    }
}
