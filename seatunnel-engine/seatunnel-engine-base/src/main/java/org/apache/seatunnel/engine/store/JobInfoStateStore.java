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

package org.apache.seatunnel.engine.store;

import org.apache.seatunnel.engine.server.common.statestore.IterableStateStore;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Store for the immutable information of every job the cluster has accepted but not yet cleaned up.
 *
 * <p>After a master failover the new master rebuilds its running and pending job queues from these
 * entries, so the store is authoritative.
 */
public interface JobInfoStateStore<V> extends IterableStateStore<Long, V> {

    /**
     * Removes the entry only when it still holds the given value.
     *
     * <p>Submission cleanup uses this so an attempt cannot delete a job info record that was
     * re-submitted or rewritten by another member in the meantime.
     *
     * @param key job id
     * @param value expected stored value
     * @return {@code true} if this call removed the entry
     */
    boolean remove(Long key, V value);

    /**
     * Collects registered jobs that the coordinator has not already taken ownership of. A job may
     * be cancelled or cleaned up after this scan. The caller can reorder the returned list when
     * rebuilding its queues.
     *
     * @param ownedJobs job IDs already tracked by this coordinator
     * @return a mutable list of registrations to examine
     */
    default List<Map.Entry<Long, V>> jobsForRecovery(Set<Long> ownedJobs) {
        List<Map.Entry<Long, V>> pending = new ArrayList<>();
        for (Map.Entry<Long, V> entry : entrySet()) {
            if (!ownedJobs.contains(entry.getKey())) {
                pending.add(entry);
            }
        }
        return pending;
    }

    /** @return the observed job IDs without reading or deserializing their deployment payloads */
    Set<Long> keys();
}
