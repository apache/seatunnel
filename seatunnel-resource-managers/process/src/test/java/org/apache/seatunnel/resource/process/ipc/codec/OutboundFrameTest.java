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

package org.apache.seatunnel.resource.process.ipc.codec;

import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.ipc.protocol.TrafficClass;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.Random;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OutboundFrameTest {
    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 1, IpcFrameHeader.SEGMENT_BYTES})
    void fragmentedWritesPreserveWireBoundariesAndReleaseOnlyReservedBytes(int tail)
            throws Exception {
        IpcSettings settings = IpcSettings.defaults();
        int segment = settings.segmentBytes();
        byte[] payload = new byte[segment + tail];
        new Random(42).nextBytes(payload);
        Semaphore budget = new Semaphore(payload.length);
        OutboundFrame frame =
                new OutboundFrame(
                        1L,
                        IpcMessage.RESPONSE,
                        TrafficClass.CONTROL,
                        budget::tryAcquire,
                        budget,
                        settings);
        frame.write(payload, 0, segment - 2);
        frame.write(payload[segment - 2]);
        frame.write(payload, segment - 1, tail + 1);
        assertThrows(RejectedExecutionException.class, () -> frame.write(0));
        assertEquals(tail <= 0, frame.isSmallReply());
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        frame.writeFrameTo(new DataOutputStream(wire));
        frame.written();
        assertEquals(payload.length, budget.availablePermits());

        DataInputStream input = new DataInputStream(new ByteArrayInputStream(wire.toByteArray()));
        assertEquals(payload.length, IpcFrameHeader.readFrom(input).length);
        byte[] actual = new byte[payload.length];
        input.readFully(actual, 0, Math.min(segment, payload.length));
        if (tail > 0) {
            assertEquals(IpcFrameHeader.CONTINUE_PAYLOAD, input.readUnsignedByte());
            input.readFully(actual, segment, tail);
        }
        assertArrayEquals(payload, actual);
        assertEquals(-1, input.read());
    }
}
