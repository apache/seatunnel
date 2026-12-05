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

/**
 * Store for the records that keep a cleanup deferred until its delay has elapsed.
 *
 * <p>Cleanup records need three operations the plain {@link IterableStateStore} contract does not
 * expose: a conditional remove so a stale executor run cannot delete a newer record, a conditional
 * replace so one attempt updates its own record, and a per-key lock so two members do not clean the
 * same pipeline at the same time. Iteration returns a snapshot. After acquiring a key lock, re-read
 * the record before issuing a worker command: restore can invalidate a scanned record before the
 * cleaner obtains the lock. Cleanup and restore use the same lock across members for that key.
 *
 * @param <K> key type
 * @param <V> record type
 */
public interface CleanupStateStore<K, V> extends IterableStateStore<K, V> {

    /**
     * Removes the entry only when it still holds the expected record.
     *
     * @param key entry key
     * @param value record the caller processed
     * @return {@code true} when the entry was removed
     */
    boolean remove(K key, V value);

    /**
     * Replaces the entry only when it still holds the expected record.
     *
     * @param key entry key
     * @param oldValue record the caller started from
     * @param newValue record to store
     * @return {@code true} when the entry was replaced
     */
    boolean replace(K key, V oldValue, V newValue);

    /**
     * Acquires exclusive ownership of this key on the calling thread. Hold it across the
     * worker-side cleanup and its conditional write, and release it in a finally block.
     *
     * @param key entry key
     */
    void lock(K key);

    /**
     * Releases the lock acquired by the calling thread.
     *
     * @param key entry key
     */
    void unlock(K key);
}
