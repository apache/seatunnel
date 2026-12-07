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

import org.apache.seatunnel.engine.store.SlotProfileStateStore;

import com.hazelcast.map.IMap;

import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.UnaryOperator;

/**
 * {@link SlotProfileStateStore} backed by a Hazelcast {@link IMap}.
 *
 * <p>Engine code is not expected to reference this class directly; it is created only while the
 * Hazelcast control plane is bootstrapped.
 */
public class HazelcastSlotProfileStateStore<P, T, S> implements SlotProfileStateStore<P, T, S> {

    private final IMap<P, Map<T, S>> map;

    private final UnaryOperator<Map<T, S>> wireSlots;

    public HazelcastSlotProfileStateStore(IMap<P, Map<T, S>> map) {
        this(map, UnaryOperator.identity());
    }

    public HazelcastSlotProfileStateStore(
            IMap<P, Map<T, S>> map, UnaryOperator<Map<T, S>> wireSlots) {
        this.wireSlots = Objects.requireNonNull(wireSlots, "wireSlots");
        this.map = Objects.requireNonNull(map, "map");
    }

    @Override
    public Map<T, S> get(P key) {
        return map.get(key);
    }

    @Override
    public void put(P key, Map<T, S> value) {
        map.put(key, wireSlots.apply(value));
    }

    @Override
    public Map<T, S> putIfAbsent(P key, Map<T, S> value) {
        return map.putIfAbsent(key, wireSlots.apply(value));
    }

    @Override
    public void remove(P key) {
        map.remove(key);
    }

    @Override
    public boolean containsKey(P key) {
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
    public Set<Map.Entry<P, Map<T, S>>> entrySet() {
        return map.entrySet();
    }

    @Override
    public Collection<Map<T, S>> values() {
        return map.values();
    }

    @Override
    public void forEach(BiConsumer<P, Map<T, S>> action) {
        map.forEach(action);
    }
}
