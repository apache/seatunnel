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

import org.apache.seatunnel.engine.store.JobInfoStateStore;

import com.hazelcast.map.IMap;

import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * {@link JobInfoStateStore} backed by a Hazelcast {@link IMap}.
 *
 * <p>Engine code is not expected to reference this class directly; it is created only while the
 * Hazelcast control plane is bootstrapped.
 */
public class HazelcastJobInfoStateStore<V> implements JobInfoStateStore<V> {

    private final IMap<Long, V> map;

    public HazelcastJobInfoStateStore(IMap<Long, V> map) {
        this.map = Objects.requireNonNull(map, "map");
    }

    @Override
    public V get(Long key) {
        return map.get(key);
    }

    @Override
    public void put(Long key, V value) {
        map.put(key, value);
    }

    @Override
    public V putIfAbsent(Long key, V value) {
        return map.putIfAbsent(key, value);
    }

    @Override
    public void remove(Long key) {
        map.remove(key);
    }

    @Override
    public boolean remove(Long key, V value) {
        return map.remove(key, value);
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
    public Set<Map.Entry<Long, V>> entrySet() {
        return map.entrySet();
    }

    @Override
    public Set<Long> keys() {
        return map.keySet();
    }

    @Override
    public Collection<V> values() {
        return map.values();
    }
}
