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

package org.apache.seatunnel.engine.server.common.statestore.jobstate.hazelcast;

import org.apache.seatunnel.engine.server.common.statestore.jobstate.JobStateStore;

import com.hazelcast.map.IMap;

import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;

/**
 * {@link JobStateStore} backed by a Hazelcast {@link IMap}.
 *
 * <p>Engine code is not expected to reference this class directly; it is created only while the
 * Hazelcast control plane is bootstrapped.
 */
public class HazelcastJobStateStore implements JobStateStore {

    private final IMap<Object, Object> map;

    public HazelcastJobStateStore(IMap<Object, Object> map) {
        this.map = Objects.requireNonNull(map, "map");
    }

    @Override
    public Object get(Object key) {
        return map.get(key);
    }

    @Override
    public void put(Object key, Object value) {
        map.put(key, value);
    }

    @Override
    public Object putIfAbsent(Object key, Object value) {
        return map.putIfAbsent(key, value);
    }

    @Override
    public void remove(Object key) {
        map.remove(key);
    }

    @Override
    public boolean containsKey(Object key) {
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
    public void set(Object key, Object value) {
        map.set(key, value);
    }

    @Override
    public Object compute(Object key, BiFunction<Object, Object, Object> remappingFunction) {
        return map.compute(key, remappingFunction);
    }

    @Override
    public Set<Object> keys() {
        return map.keySet();
    }
}
