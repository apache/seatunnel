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

package org.apache.seatunnel.engine.protocol;

import org.apache.seatunnel.api.common.metrics.Meter;
import org.apache.seatunnel.api.common.metrics.Unit;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.net.ProtocolException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class WorkerCommandProtocolTest {
    @Test
    void checkpointCarriesExactTaskIdsStateAndBothCloseSets() throws Exception {
        TaskGroupLocation group = new TaskGroupLocation(19, 2, 4);
        TaskLocation draining = new TaskLocation(group, 5, 3);
        draining.setTaskID(Long.MAX_VALUE);
        TaskLocation closed = new TaskLocation(group, 1, 1);
        CheckpointBarrier barrier =
                new CheckpointBarrier(
                        42L,
                        789L,
                        CheckpointType.CHECKPOINT_TYPE,
                        Collections.singleton(draining),
                        Collections.singleton(closed));
        List<ActionSubtaskState> states =
                Arrays.asList(
                        new ActionSubtaskState(
                                new ActionStateKey("reader/1"),
                                -1,
                                Arrays.asList(new byte[0], new byte[] {1, 2, 3})),
                        new ActionSubtaskState(new ActionStateKey("absent"), 7, null));
        int magic = WorkerCommandProtocol.MAGIC;
        byte[] bytes =
                MemberRpcFrame.encode(
                        magic,
                        WorkerCommandProtocol.Command.ACK_CHECKPOINT.id,
                        out -> {
                            WorkerCommandProtocol.writeBarrier(out, barrier);
                            WorkerCommandProtocol.writeStates(out, states);
                        });
        assertArrayEquals(new byte[] {0x5a, 0x57, 0x4b, 0x52, 0, 1, 0, 3}, Arrays.copyOf(bytes, 8));
        MemberRpcFrame.Reader frame = MemberRpcFrame.open(bytes, magic);
        CheckpointBarrier copy = WorkerCommandProtocol.readBarrier(frame.input());
        assertEquals(barrier, copy);
        assertEquals(Collections.singleton(draining), copy.getPrepareCloseTasks());
        assertEquals(Collections.singleton(closed), copy.getClosedTasks());
        List<ActionSubtaskState> restored = WorkerCommandProtocol.readStates(frame.input());
        assertEquals("reader/1", restored.get(0).getStateKey().getName());
        assertEquals(-1, restored.get(0).getIndex());
        assertArrayEquals(new byte[0], restored.get(0).getState().get(0));
        assertArrayEquals(new byte[] {1, 2, 3}, restored.get(0).getState().get(1));
        assertNull(restored.get(1).getState());
        frame.end();
    }

    @Test
    void boundsCollectionLengthsBeforeAllocating() {
        DataInputStream in =
                new DataInputStream(new ByteArrayInputStream(new byte[] {0x7f, -1, -1, -1}));
        assertThrows(ProtocolException.class, () -> WorkerCommandProtocol.readBlobs(in));
    }

    @Test
    void exchangesMetricValuesWithoutSerializingLiveInstruments() throws Exception {
        SeaTunnelMetricsContext context = new SeaTunnelMetricsContext();
        context.counter("read").set(Long.MAX_VALUE);
        context.meter("rate").markEvent(33);
        Meter customRate = mock(Meter.class);
        when(customRate.name()).thenReturn("transfer");
        when(customRate.unit()).thenReturn(Unit.BYTES);
        when(customRate.getCount()).thenReturn(9000L);
        when(customRate.getRate()).thenReturn(12.75);
        context.meter("wire.rate", customRate);
        byte[] bytes =
                MemberRpcFrame.encode(
                        WorkerCommandProtocol.MAGIC,
                        24,
                        out -> {
                            WorkerMetricsProtocol.write(out, context);
                            WorkerMetricsProtocol.write(out, null);
                        });
        MemberRpcFrame.Reader frame = MemberRpcFrame.open(bytes, WorkerCommandProtocol.MAGIC);
        SeaTunnelMetricsContext copy = WorkerMetricsProtocol.read(frame.input());
        assertEquals(Long.MAX_VALUE, copy.counter("read").getCount());
        assertEquals(33, copy.meter("rate").getCount());
        Meter reported = copy.meter("wire.rate");
        assertEquals("transfer", reported.name());
        assertEquals(Unit.BYTES, reported.unit());
        assertEquals(9000L, reported.getCount());
        assertEquals(12.75, reported.getRate());
        assertNull(WorkerMetricsProtocol.read(frame.input()));
        frame.end();
    }
}
