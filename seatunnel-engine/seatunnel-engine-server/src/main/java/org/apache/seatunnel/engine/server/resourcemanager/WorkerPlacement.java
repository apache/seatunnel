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
package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.engine.server.MemberVersionCheck;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import com.hazelcast.cluster.Address;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Chooses the workers that may receive new slots.
 *
 * <p>A draining worker never does. While workers of several SeaTunnel versions are in the cluster,
 * only those on the version of the master do, so a pipeline that leaves an old worker during a
 * rolling upgrade is not placed on another old worker and moved again later. If no worker is on the
 * version of the master, all workers that are not draining are used.
 */
public final class WorkerPlacement {

    /**
     * Attribute a worker reports with its profile while it is draining. The worker sets it from its
     * own state and drops a tag of the same name, so it cannot be set or cleared as a tag.
     */
    public static final String DRAINING_ATTRIBUTE = "seatunnel.draining";

    private WorkerPlacement() {}

    public static boolean isDraining(WorkerProfile worker) {
        Map<String, String> attributes = worker.getAttributes();
        return attributes != null && Boolean.parseBoolean(attributes.get(DRAINING_ATTRIBUTE));
    }

    /**
     * @param workers candidate workers, already filtered by tag
     * @param masterVersion SeaTunnel version of the master, or null if it reports none
     * @return the workers that may receive new slots; a new map
     */
    public static ConcurrentMap<Address, WorkerProfile> eligible(
            Map<Address, WorkerProfile> workers, String masterVersion) {
        ConcurrentMap<Address, WorkerProfile> notDraining = new ConcurrentHashMap<>();
        ConcurrentMap<Address, WorkerProfile> onMasterVersion = new ConcurrentHashMap<>();
        workers.forEach(
                (address, worker) -> {
                    if (isDraining(worker)) {
                        return;
                    }
                    notDraining.put(address, worker);
                    if (masterVersion != null && masterVersion.equals(versionOf(worker))) {
                        onMasterVersion.put(address, worker);
                    }
                });
        return onMasterVersion.isEmpty() ? notDraining : onMasterVersion;
    }

    private static String versionOf(WorkerProfile worker) {
        Map<String, String> attributes = worker.getAttributes();
        return attributes == null ? null : attributes.get(MemberVersionCheck.VERSION_ATTRIBUTE);
    }
}
