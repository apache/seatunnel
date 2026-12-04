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

package org.apache.seatunnel.engine.server.common.statestore.cleanup.hazelcast;

import org.apache.seatunnel.engine.server.common.statestore.cleanup.CleanupStateStore;

import com.hazelcast.map.IMap;

import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Implementation backed by a cleanup {@link IMap}. */
public class HazelcastCleanupStateStore<K, V> implements CleanupStateStore<K, V> {

    private final IMap<K, V> cleanupMap;

    public HazelcastCleanupStateStore(IMap<K, V> cleanupMap) {
        this.cleanupMap = Objects.requireNonNull(cleanupMap, "cleanupMap");
    }

    @Override
    public V get(K key) {
        return cleanupMap.get(key);
    }

    @Override
    public void put(K key, V value) {
        cleanupMap.put(key, value);
    }

    @Override
    public V putIfAbsent(K key, V value) {
        return cleanupMap.putIfAbsent(key, value);
    }

    @Override
    public void remove(K key) {
        cleanupMap.remove(key);
    }

    @Override
    public boolean containsKey(K key) {
        return cleanupMap.containsKey(key);
    }

    @Override
    public boolean isEmpty() {
        return cleanupMap.isEmpty();
    }

    @Override
    public int size() {
        return cleanupMap.size();
    }

    @Override
    public Set<Map.Entry<K, V>> entrySet() {
        return cleanupMap.entrySet();
    }

    @Override
    public Collection<V> values() {
        return cleanupMap.values();
    }

    @Override
    public boolean remove(K key, V value) {
        return cleanupMap.remove(key, value);
    }

    @Override
    public boolean replace(K key, V oldValue, V newValue) {
        return cleanupMap.replace(key, oldValue, newValue);
    }

    @Override
    public void lock(K key) {
        cleanupMap.lock(key);
    }

    @Override
    public void unlock(K key) {
        cleanupMap.unlock(key);
    }
}
