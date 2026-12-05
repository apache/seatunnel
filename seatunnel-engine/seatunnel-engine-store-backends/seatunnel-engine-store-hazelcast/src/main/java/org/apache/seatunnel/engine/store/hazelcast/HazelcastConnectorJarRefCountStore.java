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

package org.apache.seatunnel.engine.store.hazelcast;

import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;

import com.hazelcast.map.IMap;

import java.util.Collection;
import java.util.Map;
import java.util.function.LongFunction;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

/** Preserves the released map's key and value formats and serializes file ownership per archive. */
public final class HazelcastConnectorJarRefCountStore<K, V>
        implements ConnectorJarRefCountStore<K> {
    private final IMap<K, V> map;
    private final ToLongFunction<V> count;
    private final LongFunction<V> value;

    public HazelcastConnectorJarRefCountStore(
            IMap<K, V> map, ToLongFunction<V> count, LongFunction<V> value) {
        this.map = map;
        this.count = count;
        this.value = value;
    }

    @Override
    public void retain(K key, Runnable installIfMissing) {
        map.lock(key);
        try {
            V current = map.get(key);
            if (current == null) {
                installIfMissing.run();
            }
            map.set(
                    key,
                    value.apply(current == null ? 1 : Math.max(0, count.applyAsLong(current)) + 1));
        } finally {
            map.unlock(key);
        }
    }

    @Override
    public boolean retainIfPresent(K key) {
        map.lock(key);
        try {
            V current = map.get(key);
            if (current == null) {
                return false;
            }
            map.set(key, value.apply(Math.max(0, count.applyAsLong(current)) + 1));
            return true;
        } finally {
            map.unlock(key);
        }
    }

    @Override
    public void release(K key) {
        map.lock(key);
        try {
            V current = map.get(key);
            if (current != null && count.applyAsLong(current) > 0) {
                map.set(key, value.apply(count.applyAsLong(current) - 1));
            }
        } finally {
            map.unlock(key);
        }
    }

    @Override
    public boolean contains(K key) {
        return map.containsKey(key);
    }

    @Override
    public Collection<K> unusedKeys() {
        return map.entrySet().stream()
                .filter(entry -> count.applyAsLong(entry.getValue()) <= 0)
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
    }

    @Override
    public void deleteIfUnused(K key, Runnable delete) {
        map.lock(key);
        try {
            V current = map.get(key);
            if (current != null && count.applyAsLong(current) <= 0) {
                delete.run();
                map.delete(key);
            }
        } finally {
            map.unlock(key);
        }
    }

    @Override
    public int size() {
        return map.size();
    }

    @Override
    public long totalReferences() {
        return map.values().stream().mapToLong(count).sum();
    }
}
