/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.seatunnel.engine.imap.storage.api;

import java.io.IOException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Persistence contract for a named map. Bulk mutation results identify keys that were not stored or
 * deleted and can be retried separately. Implementations that retain expiry metadata expose it
 * through the expiration-aware methods.
 */
public interface IMapStorage {

    /**
     * Opens the storage namespace described by the map's configuration before any records are
     * loaded or written.
     */
    public void initialize(Map<String, Object> properties);

    /**
     * Persists one entry.
     *
     * @return true if the write succeeded
     */
    public boolean store(Object key, Object value);

    /**
     * Persists a batch of entries.
     *
     * @return keys that could not be stored, or an empty set on complete success
     */
    public Set<Object> storeAll(Map<Object, Object> map);

    /**
     * Persists a value with its absolute expiration time. Backends that retain expiry metadata use
     * this deadline during retries and recovery.
     *
     * <p>Storages that do not persist expiration times store the pair without it, so the entry
     * never expires after it is loaded again.
     *
     * @param key storage key
     * @param value storage value
     * @param expirationTime epoch milliseconds at which the entry expires, or {@link
     *     ExpirableValue#NO_EXPIRATION_TIME}
     * @return whether the write succeeded
     */
    default boolean store(Object key, Object value, long expirationTime) {
        return store(key, value);
    }

    /**
     * Persists entries with their absolute expiration times. The default delegates to {@link
     * #storeAll(Map)} and discards expiry metadata.
     *
     * @return keys that could not be stored, or an empty set on complete success
     */
    default Set<Object> storeAllWithExpirationTime(Map<Object, ExpirableValue> map) {
        Map<Object, Object> values = new HashMap<>(map.size());
        map.forEach((key, value) -> values.put(key, value.getValue()));
        return storeAll(values);
    }

    /**
     * Removes the persisted entry for a key.
     *
     * @return true if the deletion succeeded
     */
    public boolean delete(Object key);

    /**
     * Removes the supplied keys from persistent storage.
     *
     * @return keys that could not be deleted, or an empty set on complete success
     */
    public Set<Object> deleteAll(Collection<Object> keys);

    /**
     * Returns the map entries reconstructed from storage.
     *
     * @throws IOException if the persisted records cannot be read
     */
    public Map<Object, Object> loadAll() throws IOException;

    /**
     * Loads live entries together with their original expiration times. Implementations that retain
     * expiry metadata must omit entries whose expiration time has passed.
     *
     * <p>Storages that do not persist expiration times return every entry with {@link
     * ExpirableValue#NO_EXPIRATION_TIME}.
     *
     * @return storage key to value and expiration time
     */
    default Map<Object, ExpirableValue> loadAllWithExpirationTime() throws IOException {
        Map<Object, Object> values = loadAll();
        Map<Object, ExpirableValue> result = new HashMap<>(values.size());
        values.forEach((key, value) -> result.put(key, new ExpirableValue(value)));
        return result;
    }

    /** Returns the keys present after replaying stored updates and deletions. */
    public Set<Object> loadAllKeys();

    /**
     * Releases the storage instance.
     *
     * @param deleteAllFileFlag whether to also delete the persistent files owned by this map
     */
    public void destroy(boolean deleteAllFileFlag);
}
