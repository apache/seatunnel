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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Worker-registration attributes that carry dedicated-worker ownership.
 *
 * <p>Ownership travels as ordinary worker attributes instead of job tags: the profile already
 * serializes attributes over the engine RPC transport, and a user-supplied tag could otherwise
 * impersonate another job's worker. In shared mode no attribute is written, so the shared
 * scheduling path is unchanged.
 *
 * <p>Two roles exist in a dedicated cluster. A resident worker is an <em>agent</em>: it exposes no
 * slots and only launches child processes. A child worker is owned by exactly one job and is the
 * only kind of worker a dedicated job may schedule on.
 */
@Experimental
public final class DedicatedWorkerAttributes {

    /** Role marker, either {@link #ROLE_AGENT} or {@link #ROLE_WORKER}. */
    public static final String ROLE = "seatunnel.dedicated.role";

    /** Resident worker that launches child workers and exposes no slots. */
    public static final String ROLE_AGENT = "agent";

    /** Child worker that runs the tasks of one job. */
    public static final String ROLE_WORKER = "worker";

    /** Job that owns a child worker; empty for an agent. */
    public static final String OWNER_JOB_ID = "seatunnel.dedicated.owner-job-id";

    /** Platform identity the driver allocated when it launched this child worker. */
    public static final String RESOURCE_ID = "seatunnel.dedicated.resource-id";

    /** Memory in MiB an agent may hand out to child workers on its host. */
    public static final String HOST_CAPACITY_MB = "seatunnel.dedicated.host-capacity-mb";

    private DedicatedWorkerAttributes() {}

    /**
     * Builds the attributes of a resident agent.
     *
     * @param hostCapacityMb memory available to dedicated workers on that host
     * @return immutable attributes, never null
     */
    public static Map<String, String> agent(int hostCapacityMb) {
        Map<String, String> attributes = new HashMap<>();
        attributes.put(ROLE, ROLE_AGENT);
        attributes.put(HOST_CAPACITY_MB, Integer.toString(hostCapacityMb));
        return Collections.unmodifiableMap(attributes);
    }

    /**
     * Builds the attributes of a child worker.
     *
     * @param ownerJobId job that owns the worker
     * @param resourceId platform identity of the worker
     * @return immutable attributes, never null
     */
    public static Map<String, String> worker(long ownerJobId, String resourceId) {
        if (ownerJobId <= 0) {
            throw new IllegalArgumentException("ownerJobId must be positive");
        }
        if (resourceId == null || resourceId.trim().isEmpty()) {
            throw new IllegalArgumentException("resourceId must not be empty");
        }
        Map<String, String> attributes = new HashMap<>();
        attributes.put(ROLE, ROLE_WORKER);
        attributes.put(OWNER_JOB_ID, Long.toString(ownerJobId));
        attributes.put(RESOURCE_ID, resourceId);
        return Collections.unmodifiableMap(attributes);
    }

    /** @return true when the attributes describe an agent that exposes no slots */
    public static boolean isAgent(Map<String, String> attributes) {
        return attributes != null && ROLE_AGENT.equals(attributes.get(ROLE));
    }

    /** @return true when the attributes describe a child worker */
    public static boolean isDedicatedWorker(Map<String, String> attributes) {
        return attributes != null && ROLE_WORKER.equals(attributes.get(ROLE));
    }

    /**
     * Reads the job that owns a worker.
     *
     * @param attributes worker-registration attributes
     * @return owner job id, or {@code -1} when the worker is not a dedicated child
     */
    public static long ownerJobId(Map<String, String> attributes) {
        if (!isDedicatedWorker(attributes)) {
            return -1L;
        }
        String value = attributes.get(OWNER_JOB_ID);
        if (value == null) {
            return -1L;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    /**
     * Reads the platform identity of a child worker.
     *
     * @param attributes worker-registration attributes
     * @return resource id, or null when the worker is not a dedicated child
     */
    public static String resourceId(Map<String, String> attributes) {
        return isDedicatedWorker(attributes) ? attributes.get(RESOURCE_ID) : null;
    }

    /**
     * Reads the capacity an agent reported for its host.
     *
     * @param attributes worker-registration attributes
     * @return capacity in MiB, or {@code -1} when the worker is not an agent or reported none
     */
    public static int hostCapacityMb(Map<String, String> attributes) {
        if (!isAgent(attributes)) {
            return -1;
        }
        String value = attributes.get(HOST_CAPACITY_MB);
        if (value == null) {
            return -1;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return -1;
        }
    }
}
