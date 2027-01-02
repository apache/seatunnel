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
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;

import java.util.Objects;

/**
 * Normal frames share the configured outbound queue capacity, including when a scheduler inserts
 * them between segments. Only profiles with priority types need a separate pool. Its default
 * capacity covers one segment per allowed insertion, bounded by the available slots and the byte
 * semaphore's integer capacity. There is no additional inbound pool. Endpoints retaining payloads
 * must bound their own queues.
 */
public final class DefaultIpcBudgetPolicy implements IpcBudgetPolicy {
    private final IpcSettings settings;
    private final IpcBudget normal;
    private final IpcBudget priority;

    /**
     * @param settings immutable limits and traffic classification for this connection
     * @throws IllegalArgumentException if the priority budget exceeds the byte semaphore's range
     */
    public DefaultIpcBudgetPolicy(IpcSettings settings) {
        this.settings = Objects.requireNonNull(settings, "settings");
        normal = new IpcBudget(settings.maxPending, settings.maxQueuedBytes);
        priority = defaultPriorityBudget();
    }

    /**
     * Retains the default normal pool and uses the supplied pool for priority traffic. Its capacity
     * is independent of the insertion limit and does not change the wire profile.
     *
     * @param settings immutable classification and normal queue limits
     * @param priority priority pool with caller-selected frame and byte capacities
     */
    public DefaultIpcBudgetPolicy(IpcSettings settings, IpcBudget priority) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.priority = Objects.requireNonNull(priority, "priority");
        normal = new IpcBudget(settings.maxPending, settings.maxQueuedBytes);
    }

    private IpcBudget defaultPriorityBudget() {
        IpcFramingProfile profile = settings.framingProfile();
        if (!profile.hasPriorityTypes()) {
            // The insertion limit still applies to normal frames, all charged to the normal pool.
            return normal;
        }
        int frames = Math.min(settings.maxPending, profile.maxInterleavedFrames);
        try {
            int capacity = Math.multiplyExact(profile.segmentBytes, frames);
            return new IpcBudget(settings.maxPending, capacity);
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException(
                    "IPC priority budget exceeds Integer.MAX_VALUE bytes", overflow);
        }
    }

    @Override
    public IpcBudget outboundBudget(int type) {
        if (settings.trafficClass(type) == TrafficClass.PRIORITY) {
            return priority;
        }
        return normal;
    }
}
