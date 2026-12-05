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

import org.junit.jupiter.api.Test;

import java.net.ProtocolException;
import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TaskCommandProtocolTest {
    @Test
    void pinsNetworkOrderAndRoundTripsEverySignedField() throws Exception {
        byte[] frame =
                TaskCommandProtocol.encode(
                        TaskCommandProtocol.Command.CHECKPOINT_COMPLETE,
                        -2L,
                        Integer.MIN_VALUE,
                        Long.MAX_VALUE,
                        Long.MIN_VALUE,
                        -1,
                        0x0102030405060708L);
        assertArrayEquals(new byte[] {0x5a, 0x54, 0x43, 0x4d, 0, 1, 0, 2}, Arrays.copyOf(frame, 8));
        TaskCommandProtocol.Request request = TaskCommandProtocol.decode(frame);
        assertEquals(TaskCommandProtocol.Command.CHECKPOINT_COMPLETE, request.command);
        assertEquals(-2L, request.jobId);
        assertEquals(Integer.MIN_VALUE, request.pipelineId);
        assertEquals(Long.MAX_VALUE, request.groupId);
        assertEquals(Long.MIN_VALUE, request.taskId);
        assertEquals(-1, request.index);
        assertEquals(0x0102030405060708L, request.argument);
    }

    @Test
    void rejectsUnknownCommandsVersionsUnexpectedStartPayloadAndTrailingBytes() {
        byte[] frame =
                TaskCommandProtocol.encode(
                        TaskCommandProtocol.Command.START_TASK, 1, 2, 3, 4, 5, 0);
        assertThrows(
                ProtocolException.class,
                () -> TaskCommandProtocol.decode(Arrays.copyOf(frame, 49)));
        assertThrows(
                ProtocolException.class,
                () -> TaskCommandProtocol.decode(Arrays.copyOf(frame, 47)));
        frame[5] = 2;
        assertThrows(ProtocolException.class, () -> TaskCommandProtocol.decode(frame));
        frame[5] = 1;
        frame[7] = 127;
        assertThrows(ProtocolException.class, () -> TaskCommandProtocol.decode(frame));
        frame[7] = 1;
        ByteBuffer.wrap(frame).putLong(40, 42);
        assertThrows(ProtocolException.class, () -> TaskCommandProtocol.decode(frame));
    }
}
