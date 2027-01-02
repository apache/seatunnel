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

/**
 * Owns one receive charge from header validation through synchronous dispatch. Closing the read
 * scope and handing off the charge are mutually exclusive, even if a handler retains the frame.
 * Each interleaved frame has an independent scope.
 */
public final class IpcInboundReservation implements AutoCloseable {
    private IpcBudget.Reservation charge;

    private IpcInboundReservation(IpcBudget pool, int length) {
        charge = pool.acquire(length);
    }

    /** Reserve a slot and the declared bytes, or return null if no pool was selected. */
    public static IpcInboundReservation acquire(IpcBudget pool, int length) {
        if (pool == null) {
            return null;
        }
        return new IpcInboundReservation(pool, length);
    }

    /**
     * @return the charge to be closed by the payload owner
     * @throws IllegalStateException if dispatch has ended or another consumer took ownership
     */
    public synchronized IpcBudget.Reservation transfer() {
        if (charge == null) {
            throw new IllegalStateException("No active IPC inbound reservation");
        }
        IpcBudget.Reservation owned = charge;
        charge = null;
        return owned;
    }

    /** Release an incomplete or synchronously consumed frame. A handoff leaves nothing to close. */
    @Override
    public synchronized void close() {
        if (charge != null) {
            charge.close();
            charge = null;
        }
    }
}
