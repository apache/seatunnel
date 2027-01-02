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

package org.apache.seatunnel.engine.ipc.flow;

import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException.Reason;

import java.util.concurrent.Semaphore;

/**
 * Non-blocking admission for a group of frames. Even an empty payload requires a slot. The encoder
 * charges allocated capacity as it grows, or the full backing storage of a transferred payload at
 * admission. A decoder with an inbound pool reserves the declared length up front.
 *
 * <p>If encoding or enqueueing fails, the encoder releases the slot and any reserved bytes. Once
 * enqueued, the frame holds both until the writer flushes or discards it. An inbound reservation
 * lasts through dispatch, or until the receiving owner releases a transferred payload.
 */
public final class IpcBudget {
    private final Semaphore slots;
    private final Semaphore bytes;
    private final int capacity;

    /**
     * Creates an independent limit for the frames and payload buffers held by producers.
     *
     * @param frames number of concurrent reservations
     * @param capacity maximum total payload buffer capacity in bytes
     */
    public IpcBudget(int frames, int capacity) {
        if (frames <= 0 || capacity <= 0) {
            throw new IllegalArgumentException("IPC capacity must be positive");
        }
        this.capacity = capacity;
        slots = new Semaphore(frames);
        bytes = new Semaphore(capacity);
    }

    /**
     * Reserves a slot before invoking the payload writer. Admission never waits on the reader.
     *
     * @return a reservation to transfer to the writer on successful enqueue
     * @throws IpcBudgetException if all slots are in use
     */
    public Reservation acquire() {
        return acquire(0);
    }

    /**
     * Reserve a slot and any bytes already known before encoding. Check the full retained size
     * first so a busy queue cannot hide a permanent failure, even when all slots are in use.
     *
     * @param retainedBytes initial storage to charge, or zero for a streaming encoder
     * @return the reservation owned by the submitting thread
     * @throws IpcBudgetException if the frame cannot fit or capacity is temporarily unavailable
     */
    public Reservation acquire(long retainedBytes) {
        int initial = checkGrowth(0, retainedBytes);
        if (!slots.tryAcquire()) {
            throw new IpcBudgetException(Reason.SLOTS_EXHAUSTED, "IPC frame limit reached");
        }
        if (initial != 0 && !bytes.tryAcquire(initial)) {
            slots.release();
            throw new IpcBudgetException(Reason.BYTES_EXHAUSTED, "IPC byte limit reached");
        }
        return new Reservation(initial);
    }

    /**
     * Check the full pool capacity before narrowing to the semaphore's integer permits. Subtract
     * the existing charge to avoid overflow when a composite grows a reservation.
     */
    private int checkGrowth(int reserved, long amount) {
        if (amount < 0) {
            throw new IllegalArgumentException("IPC byte charge must be non-negative");
        }
        if (amount > capacity - reserved) {
            throw new IpcBudgetException(
                    Reason.RESERVATION_TOO_LARGE,
                    "IPC reservation exceeds capacity: reserved="
                            + reserved
                            + ", additional="
                            + amount
                            + ", capacity="
                            + capacity);
        }
        return (int) amount;
    }

    /** Single-owner charge. Transfer ownership before use on another thread. */
    public final class Reservation implements AutoCloseable {
        private int reserved;

        private Reservation(int initial) {
            reserved = initial;
        }

        /**
         * Charges additional buffer capacity before allocation.
         *
         * @param amount number of extra bytes
         * @throws IpcBudgetException if the enlarged reservation cannot be admitted
         */
        public void grow(int amount) {
            grow((long) amount);
        }

        /** A composite can retain more than Integer.MAX_VALUE bytes even when its length fits. */
        public void grow(long amount) {
            if (reserved < 0) {
                throw new IllegalStateException("IPC reservation already closed");
            }
            int additional = checkGrowth(reserved, amount);
            if (!bytes.tryAcquire(additional)) {
                throw new IpcBudgetException(Reason.BYTES_EXHAUSTED, "IPC byte limit reached");
            }
            reserved += additional;
        }

        /** Returns both the accumulated buffer charge and the frame slot. */
        @Override
        public void close() {
            if (reserved >= 0) {
                bytes.release(reserved);
                reserved = -1;
                slots.release();
            }
        }
    }
}
