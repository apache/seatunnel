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

import java.net.InetSocketAddress;
import java.net.ProtocolException;
import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TaskGroupProtocolTest {
    @Test
    void preservesTaskGroupRequestLayout() throws Exception {
        byte[] bytes = {
            'Z', 'T', 'G', 'R', 0, 1, 0, 3, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0,
            8
        };
        assertArrayEquals(
                bytes, TaskGroupProtocol.request(TaskGroupProtocol.Query.GET_ADDRESS, 9, 2, 8));
        TaskGroupProtocol.Request request = TaskGroupProtocol.readRequest(bytes);
        assertEquals(TaskGroupProtocol.Query.GET_ADDRESS, request.query);
        assertEquals(9, request.jobId);
        assertEquals(2, request.pipelineId);
        assertEquals(8, request.groupId);
        assertThrows(
                ProtocolException.class,
                () -> TaskGroupProtocol.readRequest(Arrays.copyOf(bytes, 29)));
        bytes[7] = 0;
        assertThrows(ProtocolException.class, () -> TaskGroupProtocol.readRequest(bytes));
        bytes[7] = 1;
        bytes[5] = 2;
        assertThrows(ProtocolException.class, () -> TaskGroupProtocol.readRequest(bytes));
    }

    @Test
    void validatesExecutionAndAddressReplies() throws Exception {
        assertTrue(TaskGroupProtocol.readExecutionReply(TaskGroupProtocol.executionReply(true)));
        assertFalse(TaskGroupProtocol.readExecutionReply(TaskGroupProtocol.executionReply(false)));
        byte[] flag = TaskGroupProtocol.executionReply(true);
        flag[8] = 2;
        assertThrows(ProtocolException.class, () -> TaskGroupProtocol.readExecutionReply(flag));
        assertNull(TaskGroupProtocol.readAddressReply(TaskGroupProtocol.addressReply(null)));
        InetSocketAddress address = InetSocketAddress.createUnresolved("fe80::1%eth0", 65535);
        assertEquals(
                address,
                TaskGroupProtocol.readAddressReply(TaskGroupProtocol.addressReply(address)));
        byte[] bytes =
                TaskGroupProtocol.addressReply(InetSocketAddress.createUnresolved("a", 5801));
        assertThrows(
                ProtocolException.class,
                () -> TaskGroupProtocol.readAddressReply(Arrays.copyOf(bytes, 12)));
        bytes[10] = (byte) 0xff;
        assertThrows(ProtocolException.class, () -> TaskGroupProtocol.readAddressReply(bytes));
        bytes[10] = 'a';
        ByteBuffer.wrap(bytes).putShort(11, (short) 0);
        assertThrows(ProtocolException.class, () -> TaskGroupProtocol.readAddressReply(bytes));
        assertThrows(ProtocolException.class, () -> TaskGroupProtocol.readExecutionReply(bytes));
    }
}
