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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.rpc;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerAgent;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerAgentRegistry;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Mutable registry of the agents the coordinator can reach.
 *
 * <p>Membership follows the agent directory: entries appear when an agent announces itself and are
 * removed when its host leaves or its calls start failing. The driver only asks by host, so the
 * registry has no policy of its own.
 */
@Experimental
public final class HostWorkerAgentRegistry implements WorkerAgentRegistry {

    private final Map<String, WorkerAgent> agents = new ConcurrentHashMap<>();

    /**
     * Adds or replaces the agent of one host.
     *
     * @param hostId host the agent runs on
     * @param agent agent control surface
     * @return the agent previously registered for that host, or empty
     */
    public Optional<WorkerAgent> register(String hostId, WorkerAgent agent) {
        return Optional.ofNullable(
                agents.put(requireText(hostId, "hostId"), Objects.requireNonNull(agent, "agent")));
    }

    /**
     * Removes the agent of one host.
     *
     * @param hostId host whose agent is no longer reachable
     * @return the removed agent, or empty
     */
    public Optional<WorkerAgent> unregister(String hostId) {
        return hostId == null ? Optional.empty() : Optional.ofNullable(agents.remove(hostId));
    }

    /** @return hosts that currently have an agent */
    public Set<String> hosts() {
        return Collections.unmodifiableSet(new LinkedHashSet<>(agents.keySet()));
    }

    @Override
    public Optional<WorkerAgent> agentFor(String hostId) {
        return hostId == null ? Optional.empty() : Optional.ofNullable(agents.get(hostId));
    }

    private static String requireText(String value, String field) {
        Objects.requireNonNull(value, field + " must not be null");
        if (value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }
}
