/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.sls.source;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.sls.config.StartMode;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;

import com.aliyun.openservices.log.Client;
import com.aliyun.openservices.log.common.Consts;
import com.aliyun.openservices.log.common.Shard;
import com.aliyun.openservices.log.response.GetCursorResponse;
import com.aliyun.openservices.log.response.ListShardResponse;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class SlsSplitReassignmentTest {
    @SuppressWarnings("unchecked")
    private final SourceSplitEnumerator.Context<SlsSourceSplit> context =
            mock(SourceSplitEnumerator.Context.class);

    private SlsSourceSplitEnumerator enumerator(int parallelism, long interval) {
        when(context.currentParallelism()).thenReturn(parallelism);
        ConsumerMetaData metadata = new ConsumerMetaData();
        metadata.setProject("project");
        metadata.setLogstore("store");
        metadata.setStartMode(StartMode.EARLIEST);
        SlsSourceConfig config = mock(SlsSourceConfig.class);
        when(config.getConsumerMetaData()).thenReturn(metadata);
        when(config.getDiscoveryIntervalMillis()).thenReturn(interval);
        return new SlsSourceSplitEnumerator(config, context);
    }

    private SlsSourceSplit split(int shard, String cursor) {
        return new SlsSourceSplit("project", "store", "group", shard, cursor, 100);
    }

    private List<SlsSourceSplit> recordAssignments(int reader) {
        List<SlsSourceSplit> delivered = new ArrayList<>();
        doAnswer(
                        invocation -> {
                            delivered.addAll(invocation.getArgument(1));
                            return null;
                        })
                .when(context)
                .assignSplit(eq(reader), anyList());
        return delivered;
    }

    @Test
    void reassignsReturnedCursorOnceBeforeSignallingCompletion() throws Exception {
        try (MockedConstruction<Client> ignored = mockConstruction(Client.class);
                SlsSourceSplitEnumerator enumerator = enumerator(1, -1)) {
            enumerator.open();
            SlsSourceSplit first = split(0, "A");
            SlsSourceSplit returned = split(0, "B");
            enumerator.addSplitsBack(List.of(first), 0);
            enumerator.registerReader(0);
            verify(context).assignSplit(0, List.of(first));
            clearInvocations(context);

            enumerator.addSplitsBack(List.of(returned), 0);
            enumerator.registerReader(0);
            InOrder order = inOrder(context);
            order.verify(context).assignSplit(0, List.of(returned));
            order.verify(context).signalNoMoreSplits(0);
            assertEquals("B", returned.getStartCursor());
            assertEquals(Set.of(returned), enumerator.snapshotState(1).getAssignedSplit());

            clearInvocations(context);
            enumerator.registerReader(0);
            verifyNoMoreInteractions(context);
        }
    }

    @Test
    void deliversReturnedAndNewShardsTogether() throws Exception {
        try (MockedConstruction<Client> ignored = mockConstruction(Client.class);
                SlsSourceSplitEnumerator enumerator = enumerator(1, -1)) {
            enumerator.open();
            enumerator.addSplitsBack(List.of(split(0, "A")), 0);
            enumerator.registerReader(0);
            List<SlsSourceSplit> delivered = recordAssignments(0);
            SlsSourceSplit returned = split(0, "B");
            SlsSourceSplit fresh = split(1, "C");
            enumerator.addSplitsBack(List.of(returned, fresh), 0);
            enumerator.registerReader(0);
            assertEquals(2, delivered.size());
            assertEquals(Set.of(returned, fresh), Set.copyOf(delivered));
            assertEquals(Set.copyOf(delivered), enumerator.snapshotState(1).getAssignedSplit());
        }
    }

    @Test
    void keepsOtherAssignmentsWhileReturnedShardsArePending() throws Exception {
        try (MockedConstruction<Client> ignored = mockConstruction(Client.class);
                SlsSourceSplitEnumerator enumerator = enumerator(2, -1)) {
            enumerator.open();
            SlsSourceSplit retained = split(1, "retained");
            enumerator.addSplitsBack(List.of(split(0, "A"), retained, split(2, "C")), 0);
            enumerator.registerReader(0);
            List<SlsSourceSplit> delivered = recordAssignments(0);
            List<SlsSourceSplit> other = recordAssignments(1);

            SlsSourceSplit zero = split(0, "B");
            SlsSourceSplit two = split(2, "D");
            enumerator.addSplitsBack(List.of(zero, two), 0);
            assertEquals(Set.of(retained), enumerator.snapshotState(1).getAssignedSplit());
            enumerator.registerReader(0);
            assertEquals(2, delivered.size());
            assertEquals(Set.of(zero, two), Set.copyOf(delivered));
            assertTrue(other.isEmpty());
            assertEquals(
                    Set.of(zero, retained, two), enumerator.snapshotState(2).getAssignedSplit());
        }
    }

    @Test
    void discoveryKeepsReturnedCursorAndOnlyInitializesNewShards() throws Exception {
        try (MockedConstruction<Client> clients = mockConstruction(Client.class);
                SlsSourceSplitEnumerator enumerator = enumerator(1, 1000)) {
            Client client = clients.constructed().get(0);
            SlsSourceSplit returned = split(0, "B");
            enumerator.addSplitsBack(List.of(split(0, "A")), 0);
            enumerator.registerReader(0);
            enumerator.addSplitsBack(List.of(returned), 0);
            List<SlsSourceSplit> delivered = recordAssignments(0);

            ArrayList<Shard> shards = new ArrayList<>();
            shards.add(new Shard(0, "readwrite", "", "", 0));
            shards.add(new Shard(1, "readwrite", "", "", 0));
            when(client.ListShard("project", "store"))
                    .thenReturn(new ListShardResponse(Map.of(), shards));
            when(client.GetCursor("project", "store", 1, Consts.CursorMode.BEGIN))
                    .thenReturn(new GetCursorResponse(Map.of(), "C"));

            // Run the same discovery path as the scheduler without starting a background thread.
            enumerator.run();
            assertEquals(2, delivered.size());
            assertEquals(Set.copyOf(delivered), enumerator.snapshotState(1).getAssignedSplit());
            assertTrue(delivered.remove(returned));
            assertEquals(1, delivered.size());
            assertEquals(1, delivered.get(0).getShardId());
            assertEquals("C", delivered.get(0).getStartCursor());
            delivered.clear();
            enumerator.run();
            assertTrue(delivered.isEmpty());
            verify(context, never()).signalNoMoreSplits(anyInt());
            verify(client, never()).GetCursor("project", "store", 0, Consts.CursorMode.BEGIN);
            verify(client).GetCursor("project", "store", 1, Consts.CursorMode.BEGIN);
            assertEquals(2, enumerator.snapshotState(2).getAssignedSplit().size());
        }
    }
}
