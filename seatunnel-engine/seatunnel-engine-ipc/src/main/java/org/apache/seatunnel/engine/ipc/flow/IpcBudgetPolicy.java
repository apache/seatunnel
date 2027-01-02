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

/**
 * Maps an unsigned wire type to a local admission pool. Supply one policy per connection. The
 * channel borrows the pools and owns every reservation it acquires. Resolve types to long-lived
 * pools, never a new pool per lookup. Returning the same instance shares both slots and bytes.
 *
 * <p>An injected policy replaces the default pools. Size the sum of distinct pools for the
 * connection. In particular, reserve separate capacity for any traffic that must make progress when
 * another pool is full. Pool selection cannot change the wire classification, maximum message size
 * or single-segment priority limit in {@link IpcSettings}.
 *
 * <p>For example, to isolate one type and keep the default pools for the others:
 *
 * <pre>{@code
 * IpcBudget isolated = new IpcBudget(2, settings.maxMessageBytes);
 * IpcBudgetPolicy defaults = new DefaultIpcBudgetPolicy(settings);
 * IpcBudgetPolicy policy = type -> type == isolatedType
 *         ? isolated : defaults.outboundBudget(type);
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
}
