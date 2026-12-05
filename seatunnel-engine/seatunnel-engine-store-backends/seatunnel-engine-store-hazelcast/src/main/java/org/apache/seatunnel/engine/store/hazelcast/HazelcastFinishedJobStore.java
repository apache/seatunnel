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

import org.apache.seatunnel.engine.store.FinishedJobStore;

import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryExpiredListener;

import java.util.Collection;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * {@link FinishedJobStore} backed by a Hazelcast {@link IMap}.
 *
 * <p>Engine code is not expected to reference this class directly; it is created only while the
 * Hazelcast control plane is bootstrapped.
 *
 * @param <V> record type
 */
public class HazelcastFinishedJobStore<V> implements FinishedJobStore<V> {

    private final IMap<Long, V> map;
    private final UnaryOperator<V> storedValue;

    public HazelcastFinishedJobStore(IMap<Long, V> map) {
        this(map, null);
    }

    /** Applies the released storage representation before a value crosses the map boundary. */
    public HazelcastFinishedJobStore(IMap<Long, V> map, UnaryOperator<V> storedValue) {
        this.storedValue = storedValue;
        this.map = Objects.requireNonNull(map, "map");
    }

    private V valueForWrite(V value) {
        return storedValue == null ? value : storedValue.apply(value);
    }

    @Override
    public V get(Long key) {
        return map.get(key);
    }

    @Override
    public void put(Long key, V value) {
        map.put(key, valueForWrite(value));
    }

    @Override
    public V putIfAbsent(Long key, V value) {
        return map.putIfAbsent(key, valueForWrite(value));
    }

    @Override
    public void remove(Long key) {
        map.remove(key);
    }

    @Override
    public boolean containsKey(Long key) {
        return map.containsKey(key);
    }

    @Override
    public boolean isEmpty() {
        return map.isEmpty();
    }

    @Override
    public int size() {
        return map.size();
    }

    @Override
    public void putWithExpiry(Long key, V value, int expireMinutes) {
        map.put(key, valueForWrite(value), expireMinutes, TimeUnit.MINUTES);
    }

    @Override
    public V computeIfAbsent(Long key, Function<Long, V> mappingFunction) {
        return map.computeIfAbsent(
                key, storedValue == null ? mappingFunction : mappingFunction.andThen(storedValue));
    }

    @Override
    public V getOrDefault(Long key, V defaultValue) {
        return map.getOrDefault(key, defaultValue);
    }

    @Override
    public Collection<V> values() {
        return map.values();
    }

    @Override
    public UUID addExpiryListener(BiConsumer<Long, V> listener) {
        EntryExpiredListener<Long, V> entryListener =
                event -> listener.accept(event.getKey(), event.getOldValue());
        return map.addEntryListener(entryListener, true);
    }

    @Override
    public void removeExpiryListener(UUID listenerId) {
        if (listenerId != null) {
            map.removeEntryListener(listenerId);
        }
    }
}
