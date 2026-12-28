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

package org.apache.seatunnel.engine.server.common.statestore.inmemory;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.server.common.statestore.IterableStateStore;

import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Key-value state held in process memory.
 *
 * <p>It is the base of the quorum plane's state stores: a coordinator without a Hazelcast map keeps
 * the same semantics through a concurrent map. Iteration returns a live view of the map, which is
 * how the Hazelcast implementations behave for their callers.
 *
 * @param <K> key type
 * @param <V> value type
 */
@Experimental
public class InMemoryStateStore<K, V> implements IterableStateStore<K, V> {

    protected final ConcurrentHashMap<K, V> values;

    public InMemoryStateStore() {
        this(new ConcurrentHashMap<>());
    }

    protected InMemoryStateStore(ConcurrentHashMap<K, V> values) {
        this.values = Objects.requireNonNull(values, "values");
    }

    @Override
    public V get(K key) {
        return values.get(key);
    }

    @Override
    public void put(K key, V value) {
        values.put(key, value);
    }

    @Override
    public V putIfAbsent(K key, V value) {
        return values.putIfAbsent(key, value);
    }

    @Override
    public void remove(K key) {
        values.remove(key);
    }

    @Override
    public boolean containsKey(K key) {
        return values.containsKey(key);
    }

    @Override
    public boolean isEmpty() {
        return values.isEmpty();
    }

    @Override
    public int size() {
        return values.size();
    }

    @Override
    public Set<Map.Entry<K, V>> entrySet() {
        return values.entrySet();
    }

    @Override
    public Collection<V> values() {
        return values.values();
    }
}
