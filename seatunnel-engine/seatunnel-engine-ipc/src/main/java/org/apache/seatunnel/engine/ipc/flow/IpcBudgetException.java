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

/**
 * A local pool could not admit a frame. An outbound rejection happens before enqueueing, so the
 * endpoint can decide whether to retry. Inbound rejection closes the connection before reading the
 * payload. Inspect the reason rather than parsing the message.
 */
public final class IpcBudgetException extends RejectedExecutionException {
    private static final long serialVersionUID = 1L;

    /** Why the selected pool could not admit the frame. */
    public enum Reason {
        /** Even an empty queue cannot fit the reservation. Waiting cannot make this frame fit. */
        RESERVATION_TOO_LARGE,
        /** Other reservations hold bytes that this frame could use after they drain. */
        BYTES_EXHAUSTED,
        /** All frame slots are in use, including frames still being encoded or flushed. */
        SLOTS_EXHAUSTED
    }

    private final Reason reason;

    IpcBudgetException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    /** @return the admission failure for this attempt */
    public Reason getReason() {
        return reason;
    }
}
