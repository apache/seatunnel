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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.reader.fetch;

import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StopConfig;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.option.StopMode;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.IncrementalSplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.SplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.IncrementalPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.relational.TableId;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Set;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class MySqlTimestampStartupOffsetTest {

    @Test
    public void testTimestampStartupResolvesConfiguredTimestampOnlyForBootstrapOffset() {
        BinlogOffset timestampOffset = new BinlogOffset(1716076800L);
        BinlogOffset restoredOffset = new BinlogOffset("mysql-bin.000021", 4096L);

        Assertions.assertTrue(
                MySqlSourceFetchTaskContext.shouldResolveTimestampStartupOffset(
                        StartupMode.TIMESTAMP, timestampOffset));
        Assertions.assertFalse(
                MySqlSourceFetchTaskContext.shouldResolveTimestampStartupOffset(
                        StartupMode.TIMESTAMP, restoredOffset));
    }

    @Test
    public void testCheckpointRestoreUsesPersistedBinlogOffsetAfterTimestampBootstrap() {
        BinlogOffset timestampOffset = new BinlogOffset(1716076800L);
        IncrementalSplit incrementalSplit =
                new IncrementalSplit(
                        "incremental-split",
                        Collections.singletonList(TableId.parse("test.orders")),
                        timestampOffset,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList());

        IncrementalSplitState splitState = new IncrementalSplitState(incrementalSplit);
        BinlogOffset checkpointOffset = new BinlogOffset("mysql-bin.000021", 4096L);
        splitState.setStartupOffset(checkpointOffset);

        IncrementalSplit restoredSplit = splitState.toSourceSplit();

        Assertions.assertEquals(checkpointOffset, restoredSplit.getStartupOffset());
        Assertions.assertFalse(
                MySqlSourceFetchTaskContext.shouldResolveTimestampStartupOffset(
                        StartupMode.TIMESTAMP, restoredSplit.getStartupOffset()));
    }

    @Test
    public void testRegroupingMixedTimestampAndConcreteBinlogOffsets() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        when(sourceConfig.isExactlyOnce()).thenReturn(true);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.TIMESTAMP, null, null, 1716076800_000L));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

        TableId queuedTable = TableId.parse("test.queued_orders");
        TableId progressedTable = TableId.parse("test.progressed_orders");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(queuedTable, progressedTable));
        BinlogOffset timestampOffset = new BinlogOffset(1716076800L);
        BinlogOffset concreteOffset = new BinlogOffset("mysql-bin.000021", 4096L);

        IncrementalPhaseState checkpoint =
                new IncrementalPhaseState(
                        timestampOffset,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        true,
                        Collections.singletonList(
                                new IncrementalSplit(
                                        "incremental-split-0",
                                        Collections.singletonList(queuedTable),
                                        timestampOffset,
                                        BinlogOffset.NO_STOPPING_OFFSET,
                                        Collections.emptyList())),
                        bothTables,
                        2);
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        new SplitAssigner.Context<>(
                                sourceConfig, bothTables, new HashMap<>(), new HashMap<>()),
                        1,
                        mock(OffsetFactory.class),
                        checkpoint);
        assigner.addSplits(
                Collections.singletonList(
                        new IncrementalSplit(
                                "incremental-split-1",
                                Collections.singletonList(progressedTable),
                                concreteOffset,
                                BinlogOffset.NO_STOPPING_OFFSET,
                                Collections.emptyList())));

        IncrementalSplit regrouped = assigner.getNext().get().asIncrementalSplit();
        Assertions.assertEquals(bothTables, new HashSet<>(regrouped.getTableIds()));
        Assertions.assertEquals(timestampOffset, regrouped.getStartupOffset());
        Assertions.assertEquals(
                Collections.singletonMap(progressedTable, concreteOffset),
                regrouped.getTableStartupOffsets());
        Assertions.assertFalse(assigner.getNext().isPresent());
    }
}
