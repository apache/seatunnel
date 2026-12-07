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

package org.apache.seatunnel.engine.cluster.hazelcast;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;

import com.hazelcast.cluster.Address;

import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Collection;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.function.BiFunction;
import java.util.function.Function;

import static org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints.toAddress;
import static org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints.toEndpoint;

/**
 * Mutable SeaTunnel 3.1.0 view of a registry keyed by engine member endpoints. Reads and writes on
 * either side operate on the same concurrent map. Atomic update functions run inside the backing
 * map's atomic operations; entries translate the address lazily during iteration.
 *
 * @param <V> type of the registered worker value
 */
public final class HazelcastMemberMap<V> extends AbstractMap<Address, V>
        implements ConcurrentMap<Address, V> {
    private final ConcurrentMap<MemberEndpoint, V> entries;

    /** @param entries engine-owned registry whose updates must remain visible through this view */
    public HazelcastMemberMap(ConcurrentMap<MemberEndpoint, V> entries) {
        this.entries = Objects.requireNonNull(entries, "entries");
    }

    private MemberEndpoint key(Object candidate) {
        Objects.requireNonNull(candidate, "key");
        return candidate instanceof Address ? toEndpoint((Address) candidate) : null;
    }

    @Override
    public int size() {
        return entries.size();
    }

    @Override
    public V get(Object candidate) {
        MemberEndpoint key = key(candidate);
        return key == null ? null : entries.get(key);
    }

    @Override
    public boolean containsKey(Object candidate) {
        MemberEndpoint key = key(candidate);
        return key != null && entries.containsKey(key);
    }

    @Override
    public V put(Address key, V value) {
        return entries.put(toEndpoint(key), value);
    }

    @Override
    public V putIfAbsent(Address key, V value) {
        return entries.putIfAbsent(toEndpoint(key), value);
    }

    @Override
    public V remove(Object candidate) {
        MemberEndpoint key = key(candidate);
        return key == null ? null : entries.remove(key);
    }

    @Override
    public boolean remove(Object candidate, Object value) {
        MemberEndpoint key = key(candidate);
        return key != null && entries.remove(key, value);
    }

    @Override
    public boolean replace(Address key, V oldValue, V newValue) {
        return entries.replace(toEndpoint(key), oldValue, newValue);
    }

    @Override
    public V replace(Address key, V value) {
        return entries.replace(toEndpoint(key), value);
    }

    @Override
    public V compute(Address key, BiFunction<? super Address, ? super V, ? extends V> update) {
        Objects.requireNonNull(update, "update");
        return entries.compute(toEndpoint(key), (ignored, value) -> update.apply(key, value));
    }

    @Override
    public V computeIfAbsent(Address key, Function<? super Address, ? extends V> factory) {
        Objects.requireNonNull(factory, "factory");
        return entries.computeIfAbsent(toEndpoint(key), ignored -> factory.apply(key));
    }

    @Override
    public V computeIfPresent(
            Address key, BiFunction<? super Address, ? super V, ? extends V> update) {
        Objects.requireNonNull(update, "update");
        return entries.computeIfPresent(
                toEndpoint(key), (ignored, value) -> update.apply(key, value));
    }

    @Override
    public V merge(Address key, V value, BiFunction<? super V, ? super V, ? extends V> update) {
        return entries.merge(toEndpoint(key), value, update);
    }

    @Override
    public Collection<V> values() {
        return entries.values();
    }

    @Override
    public void clear() {
        entries.clear();
    }

    @Override
    public Set<Map.Entry<Address, V>> entrySet() {
        return new AbstractSet<Map.Entry<Address, V>>() {
            @Override
            public int size() {
                return entries.size();
            }

            @Override
            public boolean contains(Object candidate) {
                if (!(candidate instanceof Map.Entry)) {
                    return false;
                }
                Map.Entry<?, ?> entry = (Map.Entry<?, ?>) candidate;
                V current = get(entry.getKey());
                return current != null && current.equals(entry.getValue());
            }

            @Override
            public boolean remove(Object candidate) {
                if (!(candidate instanceof Map.Entry)) {
                    return false;
                }
                Map.Entry<?, ?> entry = (Map.Entry<?, ?>) candidate;
                return HazelcastMemberMap.this.remove(entry.getKey(), entry.getValue());
            }

            @Override
            public Iterator<Map.Entry<Address, V>> iterator() {
                Iterator<Map.Entry<MemberEndpoint, V>> iterator = entries.entrySet().iterator();
                return new Iterator<Map.Entry<Address, V>>() {
                    @Override
                    public boolean hasNext() {
                        return iterator.hasNext();
                    }

                    @Override
                    public Map.Entry<Address, V> next() {
                        Map.Entry<MemberEndpoint, V> entry = iterator.next();
                        return new SimpleEntry<Address, V>(
                                toAddress(entry.getKey()), entry.getValue()) {
                            @Override
                            public V setValue(V value) {
                                V previous = entry.setValue(value);
                                super.setValue(value);
                                return previous;
                            }
                        };
                    }

                    @Override
                    public void remove() {
                        iterator.remove();
                    }
                };
            }
        };
    }
}
