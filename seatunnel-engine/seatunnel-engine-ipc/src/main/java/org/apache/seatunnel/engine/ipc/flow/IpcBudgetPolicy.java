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

import org.apache.seatunnel.engine.ipc.IpcSettings;
import org.apache.seatunnel.engine.ipc.protocol.InboundFrame;

import java.util.Objects;
import java.util.Optional;
import java.util.function.IntFunction;

/**
 * Maps an unsigned wire type to a local admission pool. Supply one policy per connection. The
 * channel borrows the pools and initially owns each reservation. Resolve types to long-lived pools,
 * never a new pool per lookup. Returning the same instance shares both slots and bytes.
 *
 * <p>An injected policy replaces the default pools. Size the sum of distinct pools for the
 * connection. In particular, reserve separate capacity for any traffic that must make progress when
 * another pool is full. Pool selection cannot change the local {@link IpcSettings#maxMessageBytes}
 * limit or the priority types and segment size in {@link IpcSettings#framingProfile()}.
 *
 * <p>For example, to isolate one type and keep the default pools for the others:
 *
 * <pre>{@code
 * IpcBudget isolated = new IpcBudget(2, settings.maxMessageBytes);
 * IpcBudgetPolicy defaults = new DefaultIpcBudgetPolicy(settings);
 * IpcBudgetPolicy policy = type -> {
 *     if (type == isolatedType) {
 *         return isolated;
 *     }
 *     return defaults.outboundBudget(type);
 * };
 * // Leave room for one synchronous insertion while a maximum-sized frame is in progress.
 * int receiveBytes = Math.addExact(settings.maxMessageBytes, settings.framingProfile().segmentBytes);
 * IpcBudget receive = new IpcBudget(4, receiveBytes);
 * IpcBudgetPolicy duplex = policy.withInbound(type -> Optional.of(receive));
 * }</pre>
 */
@FunctionalInterface
public interface IpcBudgetPolicy {

    /**
     * Called concurrently on submitting threads before serialization. Look up a pool without
     * blocking or acquiring permits. The encoder charges a slot even for an empty frame, plus
     * allocated page capacity or the full backing storage of a transferred payload. An admission
     * failure rejects only that write. The writer returns accepted reservations on flush or
     * discard, independently of any acknowledgement from the peer.
     *
     * @param type unsigned application type, from 0 through 255
     * @return non-null pool for this submission
     */
    IpcBudget outboundBudget(int type);

    /**
     * Called on the reader after validating the header and before allocating any payload bytes.
     * This may overlap outbound lookups. Return promptly without waiting for capacity. The reader
     * reserves one slot and the declared payload length, including for a single-segment frame. An
     * inserted frame needs its own reservation while the outer frame is charged. Use separate pools
     * if a full data pool must still allow control traffic or replies.
     *
     * <p>Rejection terminates the connection: unread payload bytes cannot be interpreted as the
     * next header. Use application-level flow control to prevent this limit being reached during
     * normal operation. The reader returns the reservation on a failed read or after synchronous
     * dispatch unless an endpoint calls {@link InboundFrame#takeOwnership()}.
     *
     * @param type unsigned application type, from 0 through 255
     * @return the receive pool, or empty to enforce only the existing wire and message limits
     */
    default Optional<IpcBudget> inboundBudget(int type) {
        return Optional.empty();
    }

    /**
     * Keep this policy's outbound pools and replace its inbound lookup. The original policy is
     * unchanged. Only the reader invokes the supplied lookup, under the same rules as {@link
     * #inboundBudget(int)}.
     *
     * @param inbound receive pool selector, returning an empty optional for unbudgeted types
     * @return a policy sharing the existing outbound reservations and limits
     */
    default IpcBudgetPolicy withInbound(IntFunction<Optional<IpcBudget>> inbound) {
        Objects.requireNonNull(inbound, "inbound");
        return new IpcBudgetPolicy() {
            @Override
            public IpcBudget outboundBudget(int type) {
                return IpcBudgetPolicy.this.outboundBudget(type);
            }

            @Override
            public Optional<IpcBudget> inboundBudget(int type) {
                return inbound.apply(type);
            }
        };
    }
}
