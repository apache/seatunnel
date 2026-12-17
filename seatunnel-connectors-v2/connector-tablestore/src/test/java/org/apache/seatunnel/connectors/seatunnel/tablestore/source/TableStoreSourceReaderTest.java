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

package org.apache.seatunnel.connectors.seatunnel.tablestore.source;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.tablestore.config.TableStoreConfig;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;

import com.alicloud.openservices.tablestore.TunnelClient;
import com.alicloud.openservices.tablestore.model.PrimaryKey;
import com.alicloud.openservices.tablestore.model.PrimaryKeyColumn;
import com.alicloud.openservices.tablestore.model.PrimaryKeyValue;
import com.alicloud.openservices.tablestore.model.Response;
import com.alicloud.openservices.tablestore.model.StreamRecord;
import com.alicloud.openservices.tablestore.model.tunnel.ChannelStatus;
import com.alicloud.openservices.tablestore.model.tunnel.CreateTunnelRequest;
import com.alicloud.openservices.tablestore.model.tunnel.CreateTunnelResponse;
import com.alicloud.openservices.tablestore.model.tunnel.DescribeTunnelResponse;
import com.alicloud.openservices.tablestore.model.tunnel.TunnelInfo;
import com.alicloud.openservices.tablestore.model.tunnel.TunnelStage;
import com.alicloud.openservices.tablestore.model.tunnel.TunnelType;
import com.alicloud.openservices.tablestore.model.tunnel.internal.Channel;
import com.alicloud.openservices.tablestore.model.tunnel.internal.CheckpointResponse;
import com.alicloud.openservices.tablestore.model.tunnel.internal.ConnectTunnelResponse;
import com.alicloud.openservices.tablestore.model.tunnel.internal.GetCheckpointResponse;
import com.alicloud.openservices.tablestore.model.tunnel.internal.HeartbeatResponse;
import com.alicloud.openservices.tablestore.model.tunnel.internal.ReadRecordsResponse;
import com.alicloud.openservices.tablestore.tunnel.worker.ProcessRecordsInput;
import com.alicloud.openservices.tablestore.tunnel.worker.TunnelWorker;
import com.alicloud.openservices.tablestore.tunnel.worker.TunnelWorkerConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TableStoreSourceReaderTest {

    private final SourceReader.Context context = mock(SourceReader.Context.class);
    private final Collector<SeaTunnelRow> output = mock(Collector.class);
    private TableStoreSourceReader reader;
    private final TableStoreSourceSplit orders = new TableStoreSourceSplit(0, "orders", "order_id");
    private final TableStoreSourceSplit customers =
            new TableStoreSourceSplit(2, "customers", "customer_id");
    private TunnelClient client;

    @BeforeEach
    void openReader() throws Exception {
        when(context.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        when(output.getCheckpointLock()).thenReturn(new Object());
        openWithMockClient();
    }

    private void openWithMockClient() throws Exception {
        reader = new TableStoreSourceReader(context, new TableStoreConfig(), null);
        try (MockedConstruction<TunnelClient> clients = mockConstruction(TunnelClient.class)) {
            reader.open();
            client = clients.constructed().get(0);
        }
        when(client.createTunnel(any()))
                .thenAnswer(
                        invocation -> {
                            CreateTunnelRequest request = invocation.getArgument(0);
                            CreateTunnelResponse response =
                                    new CreateTunnelResponse(new Response());
                            response.setTunnelId(request.getTableName());
                            return response;
                        });
    }

    @AfterEach
    void closeReader() throws Exception {
        reader.close();
    }

    @Test
    void idleReaderFinishesOnNoMoreSplits() throws Exception {
        reader.handleNoMoreSplits();
        reader.pollNext(output);
        verify(context).signalNoMoreElement();
        verify(client, never()).createTunnel(any());
    }

    @Test
    void boundedReaderWaitsForEveryTunnelToFinishBaseData() throws Exception {
        reader.addSplits(List.of(orders, customers));
        reader.handleNoMoreSplits();
        when(client.describeTunnel(any()))
                .thenReturn(
                        describe("orders", TunnelStage.ProcessStream),
                        describe("customers", TunnelStage.ProcessBaseData),
                        describe("customers", TunnelStage.ProcessStream));
        try (MockedConstruction<TunnelWorker> workers = mockConstruction(TunnelWorker.class)) {
            reader.pollNext(output);
            reader.pollNext(output);
            verify(client, times(2))
                    .createTunnel(argThat(r -> r.getTunnelType() == TunnelType.BaseData));
            verify(context, never()).signalNoMoreElement();
            List<TableStoreSourceSplit> active = reader.snapshotState(1L);
            assertEquals(2, active.size());
            assertEquals("orders", active.get(0).getTunnelId());
            assertEquals("customers", active.get(1).getTunnelId());

            reader.pollNext(output);
            verify(workers.constructed().get(0)).shutdown();
            verify(workers.constructed().get(1), never()).shutdown();
            verify(context, never()).signalNoMoreElement();
            assertEquals(List.of(active.get(1)), reader.snapshotState(2L));

            reader.pollNext(output);
            verify(client, times(2))
                    .describeTunnel(argThat(r -> r.getTableName().equals("customers")));
            verify(workers.constructed().get(1)).shutdown();
            assertEquals(List.of(), reader.snapshotState(3L));
            verify(context).signalNoMoreElement();
        }
    }

    @Test
    void sdkWorkerDeliversTheLastRecordBeforeBatchCompletion() throws Exception {
        // Run the SDK worker and channel processor against a single simulated service channel.
        ConnectTunnelResponse connection = new ConnectTunnelResponse(new Response());
        connection.setClientId("reader");
        when(client.connectTunnel(any())).thenReturn(connection);
        HeartbeatResponse heartbeat = new HeartbeatResponse(new Response());
        heartbeat.setChannels(List.of(new Channel("channel", 1L, ChannelStatus.OPEN)));
        when(client.heartbeat(any())).thenReturn(heartbeat);
        GetCheckpointResponse start = new GetCheckpointResponse();
        start.setCheckpoint("CAISAA=="); // SDK v2 token with an empty payload.
        when(client.getCheckpoint(any())).thenReturn(start);
        ReadRecordsResponse records = new ReadRecordsResponse();
        records.setRecords(List.of(orderRecord()));
        when(client.readRecords(any())).thenReturn(records);
        CountDownLatch finished = new CountDownLatch(1);
        when(client.checkpoint(argThat(request -> "finished".equals(request.getCheckpoint()))))
                .thenAnswer(
                        invocation -> {
                            finished.countDown();
                            return new CheckpointResponse(new Response());
                        });
        when(client.describeTunnel(any()))
                .thenReturn(describe("orders", TunnelStage.ProcessStream));

        reader.addSplits(List.of(orders));
        reader.handleNoMoreSplits();
        reader.pollNext(output);
        verify(context, never()).signalNoMoreElement();
        assertEquals("orders", reader.snapshotState(1L).get(0).getTunnelId());
        assertTrue(finished.await(10, TimeUnit.SECONDS));
        reader.pollNext(output);

        InOrder order = inOrder(output, client, context);
        order.verify(output).collect(any(SeaTunnelRow.class));
        order.verify(client).checkpoint(any());
        order.verify(context).signalNoMoreElement();
        assertTrue(reader.snapshotState(2L).isEmpty());
    }

    @Test
    void callbackFailureReachesTheReaderBeforeStartingAnotherTable() throws Exception {
        reader.addSplits(List.of(orders, customers));
        reader.handleNoMoreSplits();
        IllegalStateException failure = new IllegalStateException("Output failed");
        doThrow(failure).when(output).collect(any(SeaTunnelRow.class));
        List<TunnelWorkerConfig> configs = new ArrayList<>();
        try (MockedConstruction<TunnelWorker> workers =
                mockConstruction(
                        TunnelWorker.class,
                        (worker, construction) ->
                                configs.add(
                                        (TunnelWorkerConfig) construction.arguments().get(2)))) {
            reader.pollNext(output);
            ProcessRecordsInput input =
                    new ProcessRecordsInput(List.of(orderRecord()), null, "trace");
            assertSame(
                    failure,
                    assertThrows(
                            IllegalStateException.class,
                            () -> configs.get(0).getChannelProcessor().process(input)));
            assertSame(
                    failure,
                    assertThrows(IllegalStateException.class, () -> reader.pollNext(output)));
            assertEquals(1, workers.constructed().size());
            assertEquals(2, reader.snapshotState(1L).size());
            verify(context, never()).signalNoMoreElement();
        }
    }

    @Test
    void failedConnectionKeepsTheSplitAndPropagatesTheCause() throws Exception {
        reader.addSplits(List.of(orders));
        reader.handleNoMoreSplits();
        Exception failure = new Exception("Connection failed");
        try (MockedConstruction<TunnelWorker> workers =
                mockConstruction(
                        TunnelWorker.class,
                        (worker, construction) ->
                                doThrow(failure).when(worker).connectAndWorking())) {
            assertSame(failure, assertThrows(Exception.class, () -> reader.pollNext(output)));
            verify(workers.constructed().get(0)).shutdown();
            verify(context, never()).signalNoMoreElement();
            assertEquals("orders", reader.snapshotState(1L).get(0).getTunnelId());
        }
    }

    @Test
    void restoredStreamingSplitReconnectsToItsOriginalTunnel() throws Exception {
        when(context.getBoundedness()).thenReturn(Boundedness.UNBOUNDED);
        DefaultSerializer<TableStoreSourceSplit> serializer = new DefaultSerializer<>();
        reader.addSplits(List.of(orders));
        try (MockedConstruction<TunnelWorker> workers = mockConstruction(TunnelWorker.class)) {
            reader.pollNext(output);
            byte[] checkpoint = serializer.serialize(reader.snapshotState(1L).get(0));
            reader.close();
            verify(workers.constructed().get(0)).shutdown();
            openWithMockClient();
            when(client.describeTunnel(any()))
                    .thenReturn(describe("orders", TunnelStage.ProcessStream));
            reader.addSplits(List.of(serializer.deserialize(checkpoint)));
            reader.handleNoMoreSplits();
            reader.pollNext(output);
            verify(workers.constructed().get(1)).connectAndWorking();
            verify(client, never()).createTunnel(any());
            verify(client, never()).deleteTunnel(any());
            verify(context, never()).signalNoMoreElement();
        }
    }

    @Test
    void replacedTunnelCannotFinishAnOldSplit() throws Exception {
        reader.addSplits(List.of(new TableStoreSourceSplit(0, "orders", "order_id", "old")));
        reader.handleNoMoreSplits();
        when(client.describeTunnel(any())).thenReturn(describe("new", TunnelStage.ProcessStream));
        assertThrows(IllegalStateException.class, () -> reader.pollNext(output));
        verify(client, never()).deleteTunnel(any());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void streamingReaderKeepsBothTunnelsRunningAfterNoMoreSplits() throws Exception {
        when(context.getBoundedness()).thenReturn(Boundedness.UNBOUNDED);
        reader.addSplits(List.of(orders, customers));
        reader.handleNoMoreSplits();
        try (MockedConstruction<TunnelWorker> workers = mockConstruction(TunnelWorker.class)) {
            reader.pollNext(output);
            reader.pollNext(output);
            reader.pollNext(output);
            verify(client, times(2))
                    .createTunnel(argThat(r -> r.getTunnelType() == TunnelType.BaseAndStream));
            verify(client, never()).describeTunnel(any());
            verify(context, never()).signalNoMoreElement();
            assertEquals(2, workers.constructed().size());
            for (TunnelWorker worker : workers.constructed()) {
                verify(worker).connectAndWorking();
                verify(worker, never()).shutdown();
            }
        }
    }

    private static StreamRecord orderRecord() {
        StreamRecord record = new StreamRecord();
        record.setRecordType(StreamRecord.RecordType.PUT);
        record.setPrimaryKey(
                new PrimaryKey(
                        List.of(new PrimaryKeyColumn("order_id", PrimaryKeyValue.fromLong(1)))));
        record.setColumns(List.of());
        return record;
    }

    private static DescribeTunnelResponse describe(String tunnelId, TunnelStage stage) {
        TunnelInfo info = new TunnelInfo();
        info.setTunnelId(tunnelId);
        info.setStage(stage);
        DescribeTunnelResponse response = new DescribeTunnelResponse(new Response());
        response.setTunnelInfo(info);
        return response;
    }
}
