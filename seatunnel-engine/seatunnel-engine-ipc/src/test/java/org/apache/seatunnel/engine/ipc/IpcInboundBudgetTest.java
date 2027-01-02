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

import org.apache.seatunnel.engine.ipc.channel.IpcFrameHandler;
import org.apache.seatunnel.engine.ipc.flow.DefaultIpcBudgetPolicy;
import org.apache.seatunnel.engine.ipc.flow.IpcBudget;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException.Reason;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetPolicy;
import org.apache.seatunnel.engine.ipc.protocol.InboundFrame;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

/** Verify admission and ownership against the real reader, including interrupted data frames. */
class IpcInboundBudgetTest extends AbstractIpcChannelTest {
    private static final IpcFrameHandler NO_DELIVERY = (ctx, frame) -> fail("unexpected delivery");

    @ParameterizedTest
    @ValueSource(ints = {1, SEGMENT + 1})
    void rejectsBeforeReadingAnyPayload(int length) throws Exception {
        IpcBudget pool = new IpcBudget(2, SEGMENT);
        ByteArrayInputStream wire = wire(length, new byte[length]);
        try (IpcBudget.Reservation full = pool.acquire(SEGMENT)) {
            Throwable failure = read(wire, type -> pool, NO_DELIVERY);
            Reason expected =
                    length > SEGMENT ? Reason.RESERVATION_TOO_LARGE : Reason.BYTES_EXHAUSTED;
            assertBudgetRejected(expected, failure);
            assertEquals(length, wire.available());
        }
    }

    @Test
    void replacingInboundLookupPreservesOutboundPools() {
        IpcBudgetPolicy original = new DefaultIpcBudgetPolicy(SETTINGS);
        IpcBudget pool = new IpcBudget(1, SEGMENT);
        IpcBudgetPolicy duplex = original.withInbound(type -> Optional.of(pool));
        assertSame(original.outboundBudget(NORMAL), duplex.outboundBudget(NORMAL));
        assertSame(original.outboundBudget(PRIORITY), duplex.outboundBudget(PRIORITY));
        assertEquals(Optional.empty(), original.inboundBudget(NORMAL));
        assertSame(pool, duplex.inboundBudget(NORMAL).orElseThrow());
        assertEquals(
                Optional.empty(),
                duplex.withInbound(type -> Optional.empty()).inboundBudget(NORMAL));
        assertThrows(NullPointerException.class, () -> original.withInbound(null));
    }

    @Test
    void validatesTheWireLimitBeforeConsultingThePolicy() throws Exception {
        Throwable cause =
                read(
                        wire(SETTINGS.maxMessageBytes + 1, new byte[0]),
                        type -> fail("policy invoked for invalid header"),
                        NO_DELIVERY);
        assertInstanceOf(IOException.class, cause);
    }

    @Test
    void emptyFrameStillRequiresASlot() throws Exception {
        IpcBudget pool = new IpcBudget(1, SEGMENT);
        try (IpcBudget.Reservation occupied = pool.acquire()) {
            Throwable cause = read(wire(0, new byte[0]), type -> pool, NO_DELIVERY);
            assertBudgetRejected(Reason.SLOTS_EXHAUSTED, cause);
        }
    }

    @Test
    void insertedFrameUsesItsOwnPoolAndReturnsItBeforeOuterDelivery() throws Exception {
        IpcBudget data = new IpcBudget(1, SEGMENT + 1);
        IpcBudget control = new IpcBudget(1, 1);
        List<InboundFrame> delivered = new ArrayList<>();
        Throwable cause =
                read(
                        interleaved(new byte[] {7}),
                        type -> type == PRIORITY ? control : data,
                        (ctx, frame) -> {
                            assertBudgetRejected(Reason.SLOTS_EXHAUSTED, data::acquire);
                            if (frame.header.type == PRIORITY) {
                                assertBudgetRejected(Reason.SLOTS_EXHAUSTED, control::acquire);
                            } else {
                                assertRestored(control, 1);
                            }
                            delivered.add(frame);
                        });
        assertInstanceOf(EOFException.class, cause);
        assertEquals(2, delivered.size());
        assertEquals(PRIORITY, delivered.get(0).header.type);
        assertEquals(NORMAL, delivered.get(1).header.type);
        for (InboundFrame frame : delivered) {
            assertThrows(IllegalStateException.class, frame::takeOwnership);
        }
        assertRestored(data, SEGMENT + 1);
    }

    @ParameterizedTest
    @ValueSource(ints = {NORMAL, PRIORITY})
    void failedNestedAdmissionUnwindsTheOuterReservation(int insertedType) throws Exception {
        IpcBudget shared = new IpcBudget(1, SEGMENT + 1);
        ByteArrayInputStream input = interleaved(insertedType, new byte[] {7});
        Throwable cause = read(input, type -> shared, NO_DELIVERY);
        assertBudgetRejected(Reason.SLOTS_EXHAUSTED, cause);
        // The inserted payload, continuation marker and outer tail must remain unread.
        assertEquals(3, input.available());
        assertRestored(shared, SEGMENT + 1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void truncatedPayloadOrCallbackFailureReleasesBothReservations(boolean truncate)
            throws Exception {
        IpcBudget data = new IpcBudget(1, SEGMENT + 1);
        IpcBudget control = new IpcBudget(1, 1);
        ByteArrayInputStream input = interleaved(new byte[] {7});
        if (truncate) {
            input = new ByteArrayInputStream(input.readNBytes(input.available() - 3));
        }
        IOException failure = new IOException("priority handler failed");
        Throwable cause =
                read(
                        input,
                        type -> type == PRIORITY ? control : data,
                        (ctx, frame) -> {
                            assertEquals(PRIORITY, frame.header.type);
                            throw failure;
                        });
        if (truncate) {
            assertInstanceOf(EOFException.class, cause);
        } else {
            assertSame(failure, cause);
        }
        assertRestored(data, SEGMENT + 1);
        assertRestored(control, 1);
    }

    @Test
    void truncatedOuterFrameDoesNotReclaimAnOwnedPriorityPayload() throws Exception {
        IpcBudget data = new IpcBudget(1, SEGMENT + 1);
        IpcBudget control = new IpcBudget(1, 1);
        ByteArrayInputStream input = interleaved(new byte[] {7});
        // The priority frame is complete, but the final byte of the ordinary frame is missing.
        ByteArrayInputStream truncated =
                new ByteArrayInputStream(input.readNBytes(input.available() - 1));
        AtomicReference<InboundFrame.OwnedPayload> queued = new AtomicReference<>();
        Throwable cause =
                read(
                        truncated,
                        type -> type == PRIORITY ? control : data,
                        (ctx, frame) -> {
                            assertEquals(PRIORITY, frame.header.type);
                            queued.set(frame.takeOwnership());
                        });
        assertInstanceOf(EOFException.class, cause);
        try (InboundFrame.OwnedPayload owned = queued.get()) {
            assertRestored(data, SEGMENT + 1);
            assertBudgetRejected(Reason.SLOTS_EXHAUSTED, control::acquire);
            assertEquals(7, owned.payload().segment(0).get());
        }
        assertRestored(control, 1);
    }

    @Test
    void callbackFailureAfterHandoffLeavesTheChargeWithTheConsumer() throws Exception {
        IpcBudget pool = new IpcBudget(1, 1);
        IOException failure = new IOException("failed after handoff");
        AtomicReference<InboundFrame.OwnedPayload> queued = new AtomicReference<>();
        Throwable cause =
                read(
                        wire(1, new byte[] {7}),
                        type -> pool,
                        (ctx, frame) -> {
                            queued.set(frame.takeOwnership());
                            throw failure;
                        });
        try (InboundFrame.OwnedPayload owned = queued.get()) {
            assertSame(failure, cause);
            assertEquals(7, owned.payload().segment(0).get());
            assertBudgetRejected(Reason.SLOTS_EXHAUSTED, pool::acquire);
        }
        assertRestored(pool, 1);
    }

    @Test
    void transferredPayloadKeepsTheWholeChargeAcrossDisconnect() throws Exception {
        IpcBudget pool = new IpcBudget(2, SEGMENT + 1);
        AtomicReference<InboundFrame.OwnedPayload> queued = new AtomicReference<>();
        Throwable cause =
                read(
                        interleaved(new byte[] {7}),
                        type -> type == NORMAL ? pool : null,
                        (ctx, frame) -> {
                            if (frame.header.type == PRIORITY) {
                                assertThrows(IllegalStateException.class, frame::takeOwnership);
                                return;
                            }
                            assertEquals(0, frame.payload.read());
                            InboundFrame.OwnedPayload owned = frame.takeOwnership();
                            queued.set(owned);
                            assertSame(frame.bufferedPayload().orElseThrow(), owned.payload());
                            assertThrows(IllegalStateException.class, frame::takeOwnership);
                        });
        assertInstanceOf(EOFException.class, cause);
        // The test thread acts as a consumer after the reader has disconnected.
        InboundFrame.OwnedPayload owned = queued.get();
        try (owned) {
            ByteArrayOutputStream copy = new ByteArrayOutputStream();
            owned.payload().writeTo(copy);
            assertEquals(SEGMENT + 1, copy.size());
            assertEquals(9, copy.toByteArray()[SEGMENT]);
            assertBudgetRejected(Reason.BYTES_EXHAUSTED, () -> pool.acquire(1));
        }
        owned.close();
        try (IpcBudget.Reservation first = pool.acquire(SEGMENT + 1)) {
            assertBudgetRejected(Reason.BYTES_EXHAUSTED, () -> pool.acquire(1));
            try (IpcBudget.Reservation second = pool.acquire()) {
                assertBudgetRejected(Reason.SLOTS_EXHAUSTED, pool::acquire);
            }
        }
    }

    private static void assertRestored(IpcBudget pool, int bytes) {
        try (IpcBudget.Reservation all = pool.acquire(bytes)) {
            assertBudgetRejected(Reason.SLOTS_EXHAUSTED, pool::acquire);
        }
    }
}
