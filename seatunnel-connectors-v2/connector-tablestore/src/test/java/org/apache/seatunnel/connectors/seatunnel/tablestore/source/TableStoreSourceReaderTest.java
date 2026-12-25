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
import org.apache.seatunnel.api.table.type.RowKind;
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
import com.alicloud.openservices.tablestore.model.tunnel.internal.CheckpointRequest;
import com.alicloud.openservices.tablestore.model.tunnel.internal.CheckpointResponse;
import com.alicloud.openservices.tablestore.model.tunnel.internal.ConnectTunnelResponse;
import com.alicloud.openservices.tablestore.model.tunnel.internal.GetCheckpointRequest;
import com.alicloud.openservices.tablestore.model.tunnel.internal.GetCheckpointResponse;
import com.alicloud.openservices.tablestore.model.tunnel.internal.HeartbeatResponse;
import com.alicloud.openservices.tablestore.model.tunnel.internal.ReadRecordsResponse;
import com.alicloud.openservices.tablestore.tunnel.worker.ProcessRecordsInput;
import com.alicloud.openservices.tablestore.tunnel.worker.TunnelWorker;
import com.alicloud.openservices.tablestore.tunnel.worker.TunnelWorkerConfig;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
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
    void batchRestoreReplaysRowsAfterTheSinkRollsBackBehindTheService() throws Exception {
        Map<String, String> positions = new ConcurrentHashMap<>();
        CountDownLatch finished = mockChannel(positions);
        List<String> sink = new ArrayList<>();
        doAnswer(
                        invocation -> {
                            SeaTunnelRow row = invocation.getArgument(0);
                            sink.add((String) row.getField(0));
                            return null;
                        })
                .when(output)
                .collect(any(SeaTunnelRow.class));

        // Pause the second read so the engine can checkpoint after order 1.
        CountDownLatch secondRead = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        ReadRecordsResponse first = records(orderRecord(1));
        first.setNextToken("next");
        when(client.readRecords(any()))
                .thenReturn(first)
                .thenAnswer(
                        invocation -> {
                            secondRead.countDown();
                            assertTrue(resume.await(10, TimeUnit.SECONDS));
                            return records(orderRecord(2));
                        });
        reader.addSplits(List.of(orders));
        reader.handleNoMoreSplits();
        reader.pollNext(output);
        assertTrue(secondRead.await(10, TimeUnit.SECONDS));
        verify(context, never()).signalNoMoreElement();
        DefaultSerializer<TableStoreSourceSplit> serializer = new DefaultSerializer<>();
        byte[] checkpoint = serializer.serialize(reader.snapshotState(1L).get(0));
        assertEquals(List.of("1"), sink);
        reader.notifyCheckpointComplete(1L);
        resume.countDown();
        assertTrue(finished.await(10, TimeUnit.SECONDS));
        assertEquals(List.of("1", "2"), sink);
        assertEquals("finished", positions.get("orders"));
        reader.close();

        // The sink loses order 2, but the old service channel remains at its end.
        sink.remove("2");
        openWithMockClient();
        CountDownLatch replayFinished = mockChannel(positions);
        CreateTunnelResponse replay = new CreateTunnelResponse(new Response());
        replay.setTunnelId("replay");
        doReturn(replay).when(client).createTunnel(any());
        when(client.describeTunnel(any()))
                .thenReturn(
                        describe("orders", TunnelStage.ProcessStream),
                        describe("replay", TunnelStage.ProcessStream));
        when(client.readRecords(any())).thenReturn(records(orderRecord(1), orderRecord(2)));
        reader.addSplits(List.of(serializer.deserialize(checkpoint)));
        reader.handleNoMoreSplits();
        reader.pollNext(output);
        verify(client).createTunnel(argThat(r -> r.getTunnelType() == TunnelType.BaseData));
        verify(context, never()).signalNoMoreElement();
        assertTrue(replayFinished.await(10, TimeUnit.SECONDS));
        assertEquals(List.of("1", "1", "2"), sink);
        assertEquals("finished", positions.get("replay"));
        reader.pollNext(output);

        InOrder order = inOrder(output, client, context);
        order.verify(client).connectTunnel(argThat(r -> "replay".equals(r.getTunnelId())));
        order.verify(output, times(2)).collect(any(SeaTunnelRow.class));
        order.verify(client).checkpoint(any());
        order.verify(context).signalNoMoreElement();
        assertTrue(reader.snapshotState(2L).isEmpty());
    }

    private CountDownLatch mockChannel(Map<String, String> positions) {
        // Run the SDK worker and channel processor against a single simulated service channel.
        ConnectTunnelResponse connection = new ConnectTunnelResponse(new Response());
        connection.setClientId("reader");
        when(client.connectTunnel(any())).thenReturn(connection);
        HeartbeatResponse heartbeat = new HeartbeatResponse(new Response());
        heartbeat.setChannels(List.of(new Channel("channel", 1L, ChannelStatus.OPEN)));
        when(client.heartbeat(any())).thenReturn(heartbeat);
        when(client.getCheckpoint(any()))
                .thenAnswer(
                        invocation -> {
                            GetCheckpointRequest request = invocation.getArgument(0);
                            GetCheckpointResponse start = new GetCheckpointResponse();
                            // SDK v2 token with an empty payload starts a new scan.
                            start.setCheckpoint(
                                    positions.getOrDefault(request.getTunnelId(), "CAISAA=="));
                            return start;
                        });
        CountDownLatch finished = new CountDownLatch(1);
        when(client.checkpoint(argThat(request -> "finished".equals(request.getCheckpoint()))))
                .thenAnswer(
                        invocation -> {
                            CheckpointRequest request = invocation.getArgument(0);
                            positions.put(request.getTunnelId(), request.getCheckpoint());
                            finished.countDown();
                            return new CheckpointResponse(new Response());
                        });
        return finished;
    }

    private static ReadRecordsResponse records(StreamRecord... rows) {
        ReadRecordsResponse records = new ReadRecordsResponse();
        records.setRecords(List.of(rows));
        return records;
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
                    new ProcessRecordsInput(List.of(orderRecord(1)), null, "trace");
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
    void streamingRestoreReplaysDeletesFromTheCheckpointedConsumePoint() throws Exception {
        when(context.getBoundedness()).thenReturn(Boundedness.UNBOUNDED);
        DefaultSerializer<TableStoreSourceSplit> serializer = new DefaultSerializer<>();
        DescribeTunnelResponse progress = describe("orders", TunnelStage.ProcessStream);
        progress.setTunnelConsumePoint(new Date(2000L));
        when(client.describeTunnel(any())).thenReturn(progress);
        reader.addSplits(List.of(orders));
        byte[] checkpoint;
        try (MockedConstruction<TunnelWorker> workers = mockConstruction(TunnelWorker.class)) {
            reader.pollNext(output);
            reader.pollNext(output);
            checkpoint = serializer.serialize(reader.snapshotState(1L).get(0));
            reader.close();
            verify(workers.constructed().get(0)).shutdown();
        }

        openWithMockClient();
        Map<String, String> positions = new ConcurrentHashMap<>();
        positions.put("orders", "finished");
        CountDownLatch finished = mockChannel(positions);
        // The row was deleted at 2500 ms. A fresh full read alone cannot recover it.
        StreamRecord delete = orderRecord(2);
        delete.setRecordType(StreamRecord.RecordType.DELETE);
        CreateTunnelResponse replay = new CreateTunnelResponse(new Response());
        replay.setTunnelId("replay");
        doReturn(replay)
                .when(client)
                .createTunnel(
                        argThat(
                                r ->
                                        r.getTunnelType() == TunnelType.Stream
                                                && r.getStreamTunnelConfig().getStartOffset()
                                                        == 2000L));
        when(client.readRecords(any())).thenReturn(records(delete));
        reader.addSplits(List.of(serializer.deserialize(checkpoint)));
        reader.handleNoMoreSplits();
        reader.pollNext(output);
        verify(client, never()).describeTunnel(any());
        assertTrue(finished.await(10, TimeUnit.SECONDS));
        verify(output)
                .collect(
                        argThat(
                                (SeaTunnelRow row) ->
                                        row.getRowKind() == RowKind.DELETE
                                                && "2".equals(row.getField(0))));
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void earlyStreamingCheckpointKeepsOriginalStartAcrossRepeatedRestores() throws Exception {
        when(context.getBoundedness()).thenReturn(Boundedness.UNBOUNDED);
        TableStoreSourceSplit early =
                new TableStoreSourceSplit(0, "orders", "order_id", "original");
        DescribeTunnelResponse original = describe("original", TunnelStage.ProcessStream);
        original.setTunnelConsumePoint(new Date(3000L));
        when(client.describeTunnel(any())).thenReturn(original);
        try (MockedConstruction<TunnelWorker> workers = mockConstruction(TunnelWorker.class)) {
            reader.addSplits(List.of(early));
            reader.pollNext(output);
            verify(client)
                    .createTunnel(
                            argThat(
                                    r ->
                                            r.getTunnelType() == TunnelType.BaseAndStream
                                                    && r.getStreamTunnelConfig().getStartOffset()
                                                            == 1000L));
            DescribeTunnelResponse replay = describe("orders", TunnelStage.ProcessBaseData);
            replay.getTunnelInfo().setCreateTime(4000L);
            when(client.describeTunnel(any())).thenReturn(replay);
            reader.pollNext(output);
            List<TableStoreSourceSplit> checkpoint = reader.snapshotState(2L);
            reader.close();

            openWithMockClient();
            reader.addSplits(checkpoint);
            reader.pollNext(output);
            assertNotEquals(
                    checkpoint.get(0).getReplayTunnelName(),
                    reader.snapshotState(3L).get(0).getReplayTunnelName());
            verify(client)
                    .createTunnel(
                            argThat(
                                    r ->
                                            r.getTunnelType() == TunnelType.BaseAndStream
                                                    && r.getStreamTunnelConfig().getStartOffset()
                                                            == 1000L));
            verify(workers.constructed().get(1)).connectAndWorking();
        }
    }

    @Test
    void missingStreamStartCannotSilentlySelectLatest() throws Exception {
        when(context.getBoundedness()).thenReturn(Boundedness.UNBOUNDED);
        DescribeTunnelResponse original = describe("original", TunnelStage.ProcessStream);
        original.getTunnelInfo().setCreateTime(0);
        original.setTunnelConsumePoint(new Date(3000L));
        when(client.describeTunnel(any())).thenReturn(original);
        reader.addSplits(List.of(orders.withTunnel("original", null)));
        assertThrows(IllegalStateException.class, () -> reader.pollNext(output));
        verify(client, never()).createTunnel(any());
        verify(client, never()).deleteTunnel(any());
    }

    @Test
    void rejectedStreamStartLeavesTheSplitPendingWithoutFallingBackToLatest() throws Exception {
        when(context.getBoundedness()).thenReturn(Boundedness.UNBOUNDED);
        TableStoreSourceSplit split = orders.withTunnel("original", null).withProgress(1000L, true);
        reader.addSplits(List.of(split));
        IllegalArgumentException expired = new IllegalArgumentException("Start offset expired");
        doThrow(expired).when(client).createTunnel(any());
        assertSame(
                expired,
                assertThrows(IllegalArgumentException.class, () -> reader.pollNext(output)));
        verify(client).createTunnel(any());
        verify(client, never()).deleteTunnel(any());
        assertEquals(List.of(split), reader.snapshotState(2L));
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
        when(client.describeTunnel(any()))
                .thenReturn(
                        describe("orders", TunnelStage.ProcessBaseData),
                        describe("customers", TunnelStage.ProcessStream));
        try (MockedConstruction<TunnelWorker> workers = mockConstruction(TunnelWorker.class)) {
            reader.pollNext(output);
            reader.pollNext(output);
            reader.pollNext(output);
            verify(client, times(2))
                    .createTunnel(argThat(r -> r.getTunnelType() == TunnelType.BaseAndStream));
            verify(client, times(2)).describeTunnel(any());
            verify(context, never()).signalNoMoreElement();
            assertEquals(2, workers.constructed().size());
            for (TunnelWorker worker : workers.constructed()) {
                verify(worker).connectAndWorking();
                verify(worker, never()).shutdown();
            }
        }
    }

    private static StreamRecord orderRecord(long id) {
        StreamRecord record = new StreamRecord();
        record.setRecordType(StreamRecord.RecordType.PUT);
        record.setPrimaryKey(
                new PrimaryKey(
                        List.of(new PrimaryKeyColumn("order_id", PrimaryKeyValue.fromLong(id)))));
        record.setColumns(List.of());
        return record;
    }

    private static DescribeTunnelResponse describe(String tunnelId, TunnelStage stage) {
        TunnelInfo info = new TunnelInfo();
        info.setTunnelId(tunnelId);
        info.setStage(stage);
        info.setCreateTime(1000L);
        DescribeTunnelResponse response = new DescribeTunnelResponse(new Response());
        response.setTunnelInfo(info);
        return response;
    }
}
