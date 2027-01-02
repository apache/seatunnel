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

import java.util.Objects;

/**
 * Two independent outbound pools per connection. Each class has its own pending slots. Normal
 * frames share the configured queue capacity and priority frames share one segment of bytes. There
 * is no additional inbound pool. Endpoints retaining payloads must bound their own queues.
 */
public final class DefaultIpcBudgetPolicy implements IpcBudgetPolicy {
    private final IpcSettings settings;
    private final IpcBudget normal;
    private final IpcBudget priority;

    /** @param settings immutable limits and traffic classification for this connection */
    public DefaultIpcBudgetPolicy(IpcSettings settings) {
        this.settings = Objects.requireNonNull(settings, "settings");
        normal = new IpcBudget(settings.maxPending, settings.maxQueuedBytes);
        priority = new IpcBudget(settings.maxPending, settings.segmentBytes);
    }

    @Override
    public IpcBudget outboundBudget(int type) {
        return settings.trafficClass(type) == TrafficClass.PRIORITY ? priority : normal;
    }
}
