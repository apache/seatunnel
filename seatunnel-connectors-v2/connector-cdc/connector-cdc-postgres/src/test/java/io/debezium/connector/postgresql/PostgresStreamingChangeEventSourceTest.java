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

package io.debezium.connector.postgresql;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.postgresql.connection.Lsn;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.connector.postgresql.connection.PostgresReplicationConnection;
import io.debezium.connector.postgresql.connection.ReplicationStream;
import io.debezium.connector.postgresql.connection.WalPositionLocator;
import io.debezium.connector.postgresql.spi.SlotState;
import io.debezium.connector.postgresql.spi.Snapshotter;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.source.spi.ChangeEventSource.ChangeEventSourceContext;
import io.debezium.util.Clock;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class PostgresStreamingChangeEventSourceTest {

    @Test
    public void shouldRejectAdvancedSlotBeforeReadingAnyRestoredWal() throws Exception {
        PostgresConnectorConfig config =
                new PostgresConnectorConfig(
                        Configuration.create()
                                .with(PostgresConnectorConfig.SLOT_NAME, "restored_slot")
                                .with(PostgresConnectorConfig.PLUGIN_NAME, "pgoutput")
                                .with("database.server.name", "restore-test")
                                .build());
        PostgresTaskContext task = mock(PostgresTaskContext.class);
        when(task.getConfig()).thenReturn(config);
        Snapshotter snapshotter = mock(Snapshotter.class);
        when(snapshotter.shouldStream()).thenReturn(true);
        PostgresConnection connection = mock(PostgresConnection.class);
        when(connection.getReplicationSlotState("restored_slot", "pgoutput"))
                .thenReturn(new SlotState(Lsn.valueOf(150L), Lsn.valueOf(50L), null, true));
        PostgresReplicationConnection replication = mock(PostgresReplicationConnection.class);
        ReplicationStream stream = mock(ReplicationStream.class);
        when(replication.startStreaming(eq(Lsn.valueOf(100L)), any(WalPositionLocator.class)))
                .thenReturn(stream);
        PostgresOffsetContext offset = mock(PostgresOffsetContext.class);
        when(offset.lsn()).thenReturn(Lsn.valueOf(200L));
        when(offset.lastCompletelyProcessedLsn()).thenReturn(Lsn.valueOf(100L));
        ErrorHandler errors =
                new ErrorHandler(PostgresConnector.class, config, mock(ChangeEventQueue.class));
        PostgresStreamingChangeEventSource source =
                new PostgresStreamingChangeEventSource(
                        config,
                        snapshotter,
                        connection,
                        null,
                        errors,
                        Clock.SYSTEM,
                        null,
                        task,
                        replication) {
                    @Override
                    protected boolean requiresRetainedWal() {
                        return true;
                    }
                };

        ChangeEventSourceContext running = mock(ChangeEventSourceContext.class);
        when(running.isRunning()).thenReturn(true, false);
        source.execute(running, new PostgresPartition("restore-test"), offset);

        Throwable failure = errors.getProducerThrowable();
        Assertions.assertTrue(failure instanceof DebeziumException);
        Assertions.assertTrue(failure.getMessage().contains("restored_slot"));
        Assertions.assertTrue(failure.getMessage().contains("required LSN " + Lsn.valueOf(100L)));
        verify(replication).startStreaming(eq(Lsn.valueOf(100L)), any(WalPositionLocator.class));
        verify(stream, never()).readPending(any());
        verify(replication).close(false);
        verify(replication, never()).close();
    }

    @Test
    public void shouldRequireContinuityAtSnapshotHandoffWithoutProcessedLsn() {
        PostgresOffsetContext offset = mock(PostgresOffsetContext.class);
        when(offset.lsn()).thenReturn(Lsn.valueOf(100L));
        Lsn start = PostgresStreamingChangeEventSource.requiredStartLsn(offset);
        Assertions.assertEquals(Lsn.valueOf(100L), start);
        for (long position : new long[] {90L, 100L}) {
            SlotState retained = new SlotState(Lsn.valueOf(position), Lsn.valueOf(50L), null, true);
            PostgresStreamingChangeEventSource.validateSlotPosition("slot", retained, start);
        }
        Assertions.assertThrows(
                DebeziumException.class,
                () -> PostgresStreamingChangeEventSource.validateSlotPosition("slot", null, start));
        SlotState recreated = new SlotState(Lsn.valueOf(101L), Lsn.valueOf(50L), null, true);
        Assertions.assertThrows(
                DebeziumException.class,
                () ->
                        PostgresStreamingChangeEventSource.validateSlotPosition(
                                "slot", recreated, start));
    }

    @Test
    public void shouldSkipRecoveryPositionSearchForBoundedBackfill() {
        PostgresOffsetContext offsetContext = mock(PostgresOffsetContext.class);
        when(offsetContext.getStreamingStoppingLsn()).thenReturn(Lsn.valueOf(200L));

        WalPositionLocator locator =
                PostgresStreamingChangeEventSource.createWalPositionLocator(
                        offsetContext, Lsn.valueOf(100L));

        Assertions.assertFalse(locator.searchingEnabled());
    }

    @Test
    public void shouldKeepRecoveryPositionSearchForUnboundedStreaming() {
        PostgresOffsetContext offsetContext = mock(PostgresOffsetContext.class);

        WalPositionLocator locator =
                PostgresStreamingChangeEventSource.createWalPositionLocator(
                        offsetContext, Lsn.valueOf(100L));

        Assertions.assertTrue(locator.searchingEnabled());
    }
}
