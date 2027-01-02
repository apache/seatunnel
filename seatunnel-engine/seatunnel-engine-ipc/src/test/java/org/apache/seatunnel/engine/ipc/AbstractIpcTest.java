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

package org.apache.seatunnel.engine.ipc;

import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException.Reason;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.concurrent.RejectedExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Small segments and budgets let real pipes exercise boundaries without large test fixtures. */
@Timeout(15)
abstract class AbstractIpcTest {
    static final int NORMAL = 231;
    static final int PRIORITY = 17;
    static final int SEGMENT = 16;
    static final IpcSettings SETTINGS =
            IpcSettings.builder()
                    .segmentBytes(SEGMENT)
                    .maxMessageBytes(64)
                    .maxPending(2)
                    .maxQueuedBytes(64)
                    .priorityTypes(type -> type == PRIORITY)
                    .build();

    static OutboundFrame<?> normalFrame(long id, OutboundFrame.PayloadWriter payload) {
        return new OutboundFrame<>(id, NORMAL, payload);
    }

    static OutboundFrame<?> priorityFrame(long id, OutboundFrame.PayloadWriter payload) {
        return new OutboundFrame<>(id, PRIORITY, payload);
    }

    static OutboundFrame<?> emptyFrame(long id, int type) {
        return new OutboundFrame<>(id, type, out -> {});
    }

    static ByteArrayInputStream interleaved(byte[] priority) throws IOException {
        return interleaved(PRIORITY, priority);
    }

    /** One ordinary frame interrupted just before its last byte. */
    static ByteArrayInputStream interleaved(int type, byte[] payload) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream data = new DataOutputStream(bytes);
        data.write(new byte[SEGMENT]);
        data.writeByte(IpcFrameHeader.INTERLEAVED_FRAME);
        new IpcFrameHeader(2, type, payload.length).writeTo(data);
        data.write(payload);
        data.writeByte(IpcFrameHeader.CONTINUE_PAYLOAD);
        data.writeByte(9);
        return wire(SEGMENT + 1, bytes.toByteArray());
    }

    static ByteArrayInputStream wire(int length, byte[] payload) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream data = new DataOutputStream(bytes);
        new IpcFramingProfile(SETTINGS).writeTo(data);
        new IpcFrameHeader(1, NORMAL, length).writeTo(data);
        data.write(payload);
        return new ByteArrayInputStream(bytes.toByteArray());
    }

    static void assertWriteRejected(IpcChannel channel, Reason reason, OutboundFrame<?> frame) {
        assertBudgetRejected(reason, () -> channel.write(frame));
    }

    static void assertBudgetRejected(Reason expected, Executable submission) {
        // Existing callers can still catch the JDK type without knowing about IPC-specific reasons.
        RejectedExecutionException failure =
                assertThrows(RejectedExecutionException.class, submission);
        assertBudgetRejected(expected, failure);
    }

    static void assertBudgetRejected(Reason expected, Throwable failure) {
        assertEquals(expected, assertInstanceOf(IpcBudgetException.class, failure).getReason());
    }
}
