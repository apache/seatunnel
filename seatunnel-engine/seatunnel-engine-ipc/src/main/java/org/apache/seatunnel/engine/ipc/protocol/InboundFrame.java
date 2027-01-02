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

package org.apache.seatunnel.engine.ipc.protocol;

import org.apache.seatunnel.engine.ipc.flow.IpcBudget;

import java.io.InputStream;
import java.util.Optional;

/**
 * One complete payload at the inbound end of the pipeline. The stream stops at this frame's last
 * byte. An interleaved frame has its own stream and is delivered before the enclosing frame.
 *
 * <p>The stream is borrowed for synchronous dispatch. With an inbound pool, transfer the payload
 * and its charge together via {@link #takeOwnership()} before handing work to another thread.
 * Without an inbound pool, retain {@link #bufferedPayload()} and account for it in the application
 * queue before returning to the reader.
 */
public final class InboundFrame {
    /** Metadata for this payload only. */
    public final IpcFrameHeader header;
    /** Single-pass view shared by the handlers that see this frame. */
    public final InputStream payload;

    private final IpcPayload buffer;
    private IpcBudget.Reservation reservation;

    /**
     * Pairs the parsed header with its bounded payload.
     *
     * @param header validated wire header
     * @param payload stream containing exactly the declared bytes
     */
    public InboundFrame(IpcFrameHeader header, InputStream payload) {
        this(header, payload, null, null);
    }

    private InboundFrame(
            IpcFrameHeader header,
            InputStream payload,
            IpcPayload buffer,
            IpcBudget.Reservation reservation) {
        this.header = header;
        this.payload = payload;
        this.buffer = buffer;
        this.reservation = reservation;
    }

    /** Build a frame from complete decoder-owned segments without copying the payload. */
    public static InboundFrame buffered(IpcFrameHeader header, IpcPayload buffer) {
        return buffered(header, buffer, null);
    }

    /**
     * Build a frame from decoder-owned segments and an optional charge acquired before reading. The
     * decoder releases any unclaimed charge in a finally block after dispatch.
     *
     * @param header validated wire metadata
     * @param buffer complete payload, with no unused page capacity
     * @param reservation inbound slot and bytes, or null for an unbudgeted frame
     */
    public static InboundFrame buffered(
            IpcFrameHeader header, IpcPayload buffer, IpcBudget.Reservation reservation) {
        if (header.length != buffer.length()) {
            throw new IllegalArgumentException("IPC payload length does not match its header");
        }
        return new InboundFrame(header, buffer.openStream(), buffer, reservation);
    }

    /**
     * Returns the full payload independently of the stream position. All frames from the built-in
     * decoder are buffered. This accessor does not extend a reservation. A custom handler can also
     * construct a stream-only frame.
     */
    public Optional<IpcPayload> bufferedPayload() {
        return Optional.ofNullable(buffer);
    }

    /**
     * Move the complete immutable payload and its reservation to one asynchronous consumer. Call
     * once from the consuming handler, before returning, and stop forwarding this frame. A
     * successful handoff outlives channel close. The consumer must close the handle after use,
     * including when queued work is discarded. If submission fails, the caller still owns it.
     *
     * <pre>{@code
     * InboundFrame.OwnedPayload owned = frame.takeOwnership();
     * try {
     *     executor.execute(() -> {
     *         try (owned) {
     *             consume(owned.payload());
     *         }
     *     });
     * } catch (RuntimeException | Error failure) {
     *     owned.close();
     *     throw failure;
     * }
     * }</pre>
     *
     * @return exclusive ownership of the admission charge, without copying any payload bytes
     * @throws IllegalStateException if no inbound pool was selected, dispatch ended or the charge
     *     was already transferred
     */
    public synchronized OwnedPayload takeOwnership() {
        if (reservation == null) {
            throw new IllegalStateException("No active IPC inbound reservation");
        }
        OwnedPayload owned = new OwnedPayload(buffer, reservation);
        reservation = null;
        return owned;
    }

    /** Decoder cleanup after dispatch. A transferred reservation belongs only to its new owner. */
    public synchronized void releaseUnclaimed() {
        if (reservation != null) {
            reservation.close();
            reservation = null;
        }
    }

    /** Single-consumer handle. Closing it does not close the channel or acknowledge the peer. */
    public static final class OwnedPayload implements AutoCloseable {
        private final IpcPayload payload;
        private final IpcBudget.Reservation reservation;

        private OwnedPayload(IpcPayload payload, IpcBudget.Reservation reservation) {
            this.payload = payload;
            this.reservation = reservation;
        }

        /**
         * @return the full payload, independent of the callback stream position, for use until
         *     close
         */
        public IpcPayload payload() {
            return payload;
        }

        /** Return both the slot and bytes exactly once, including on rejection or cancellation. */
        @Override
        public synchronized void close() {
            reservation.close();
        }
    }
}
