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
 * <p>Every record is written with a time to live, and expiry must invoke the registered listeners
 * so the engine can account for the cleanup and, for the DAG info record, release the job logs on
 * the members that ran it.
 *
 * @param <V> record type
 */
public interface FinishedJobStore<V> extends StateStore<Long, V> {

    /**
     * Stores a record that expires after the given time.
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
     * @param mappingFunction function producing the initial value
     * @return the stored value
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
     * registration belongs to the caller and must be removed on coordinator handoff.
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
