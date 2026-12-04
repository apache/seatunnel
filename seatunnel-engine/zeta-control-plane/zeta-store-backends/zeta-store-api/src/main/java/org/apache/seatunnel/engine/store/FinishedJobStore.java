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

import org.apache.seatunnel.engine.server.common.statestore.StateStore;

import java.util.Collection;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Function;

/**
 * Store for finished job history records that expire automatically.
 *
 * <p>The job-history service supplies the retention period when it writes a completed record. It
 * also subscribes to expiration for bookkeeping and for releasing logs on the workers recorded in
 * the expired DAG. A listener observes notifications during its registration; the store does not
 * replay earlier expirations when a new coordinator registers.
 *
 * @param <V> record type
 */
public interface FinishedJobStore<V> extends StateStore<Long, V> {

    /**
     * Writes or replaces a record with the supplied retention period. Repeating a successful write
     * can extend the remaining retention time.
     *
     * @param key job id
     * @param value record to store
     * @param expireMinutes time to live in minutes
     */
    void putWithExpiry(Long key, V value, int expireMinutes);

    /**
     * Returns the stored value, computing and storing the initial value when absent.
     *
     * @param key job id
     * @param mappingFunction function of an absent job ID; it should have no external side effects
     *     because concurrent attempts can evaluate it more than once
     * @return the stored value, or null when the mapping function returned null and no value was
     *     installed
     */
    V computeIfAbsent(Long key, Function<Long, V> mappingFunction);

    /**
     * Returns all stored records.
     *
     * @return stored records
     */
    Collection<V> values();

    /**
     * Registers a listener for expiration across the cluster. The callback receives the job id and
     * the old value so the coordinator can locate workers even after the entry disappears. The
     * registration belongs to the caller and must be removed on coordinator handoff. The old value
     * may be null if the backend did not supply it; handlers should tolerate a missing payload.
     * Expiration notifications do not provide a durable cleanup acknowledgement.
     *
     * @param listener consumer of the job id and the expired record
     * @return registration id that can be removed later
     */
    UUID addExpiryListener(BiConsumer<Long, V> listener);

    /**
     * Removes an expiry listener.
     *
     * <p>Removing an already removed registration is a no-op.
     *
     * @param listenerId registration id returned by {@link #addExpiryListener}
     */
    void removeExpiryListener(UUID listenerId);
}
