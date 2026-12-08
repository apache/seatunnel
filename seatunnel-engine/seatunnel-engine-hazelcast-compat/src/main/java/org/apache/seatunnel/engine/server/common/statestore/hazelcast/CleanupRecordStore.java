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

package org.apache.seatunnel.engine.server.common.statestore.hazelcast;

import org.apache.seatunnel.engine.store.CleanupStateStore;

import java.util.AbstractMap;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Adapts released cleanup records and compares the original stored representation on updates. */
final class CleanupRecordStore<K, V, W> implements CleanupStateStore<K, V> {
    private final CleanupStateStore<K, W> store;
    private final Function<V, W> encode;
    private final Function<W, V> decode;

    CleanupRecordStore(
            CleanupStateStore<K, W> store, Function<V, W> encode, Function<W, V> decode) {
        this.store = store;
        this.encode = encode;
        this.decode = decode;
    }

    private V value(W record) {
        return record == null ? null : decode.apply(record);
    }

    @Override
    public V get(K key) {
        return value(store.get(key));
    }

    @Override
    public void put(K key, V value) {
        store.put(key, encode.apply(value));
    }

    @Override
    public V putIfAbsent(K key, V value) {
        return value(store.putIfAbsent(key, encode.apply(value)));
    }

    @Override
    public void remove(K key) {
        store.remove(key);
    }

    @Override
    public boolean remove(K key, V value) {
        W stored = store.get(key);
        return stored != null
                && Objects.equals(decode.apply(stored), value)
                && store.remove(key, stored);
    }

    @Override
    public boolean replace(K key, V previous, V next) {
        W stored = store.get(key);
        return stored != null
                && Objects.equals(decode.apply(stored), previous)
                && store.replace(key, stored, encode.apply(next));
    }

    @Override
    public boolean containsKey(K key) {
        return store.containsKey(key);
    }

    @Override
    public boolean isEmpty() {
        return store.isEmpty();
    }

    @Override
    public int size() {
        return store.size();
    }

    @Override
    public void lock(K key) {
        store.lock(key);
    }

    @Override
    public void unlock(K key) {
        store.unlock(key);
    }

    @Override
    public Set<Map.Entry<K, V>> entrySet() {
        return store.entrySet().stream()
                .map(e -> new AbstractMap.SimpleImmutableEntry<>(e.getKey(), value(e.getValue())))
                .collect(Collectors.toSet());
    }

    @Override
    public Collection<V> values() {
        return store.values().stream().map(this::value).collect(Collectors.toList());
    }
}
