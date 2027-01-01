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

import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;

/**
 * Non-blocking admission for one traffic class. Each frame reserves a slot before encoding, even
 * for an empty payload. The encoder charges allocated buffer capacity as it grows, or the full
 * backing array capacity of a transferred payload at admission.
 *
 * <p>If encoding or enqueueing fails, the encoder releases the slot and any reserved bytes. Once
 * enqueued, the frame holds both until the writer flushes or discards it.
 */
public final class IpcBudget {
    private final Semaphore slots;
    private final Semaphore bytes;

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
        slots = new Semaphore(frames);
        bytes = new Semaphore(capacity);
    }

    /**
     * Reserves a slot before invoking the payload writer. Admission never waits on the reader.
     *
     * @return a reservation to transfer to the writer on successful enqueue
     * @throws RejectedExecutionException if all slots are in use
     */
    public Reservation acquire() {
        if (!slots.tryAcquire()) {
            throw new RejectedExecutionException("IPC frame limit reached");
        }
        return new Reservation();
    }

    /** A single owner grows this reservation until it hands the frame to the writer. */
    public final class Reservation implements AutoCloseable {
        private int reserved;

        private Reservation() {}

        /**
         * Charges additional buffer capacity before allocation.
         *
         * @param amount number of extra bytes
         * @throws RejectedExecutionException if the class is out of capacity
         */
        public void grow(int amount) {
            grow((long) amount);
        }

        /** A composite can retain more than Integer.MAX_VALUE bytes even when its length fits. */
        public void grow(long amount) {
            if (reserved < 0) {
                throw new IllegalStateException("IPC reservation already closed");
            }
            if (amount > Integer.MAX_VALUE || !bytes.tryAcquire(Math.toIntExact(amount))) {
                throw new RejectedExecutionException("IPC byte limit reached");
            }
            reserved += (int) amount;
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
