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

package org.apache.seatunnel.engine.server.common.statestore.timestamp.hazelcast;

import org.apache.seatunnel.engine.server.common.statestore.timestamp.StateTimestampStateStore;

import com.hazelcast.map.IMap;

import java.util.Objects;
import java.util.Set;

/** Implementation backed by the engine's Hazelcast timestamp {@link IMap}. */
public class HazelcastStateTimestampStateStore implements StateTimestampStateStore {

    private final IMap<Object, Long[]> stateTimestamps;

    public HazelcastStateTimestampStateStore(IMap<Object, Long[]> stateTimestamps) {
        this.stateTimestamps = Objects.requireNonNull(stateTimestamps, "stateTimestamps");
    }

    @Override
    public Long[] get(Object key) {
        return stateTimestamps.get(key);
    }

    @Override
    public void put(Object key, Long[] value) {
        stateTimestamps.put(key, value);
    }

    @Override
    public Long[] putIfAbsent(Object key, Long[] value) {
        return stateTimestamps.putIfAbsent(key, value);
    }

    @Override
    public void set(Object key, Long[] value) {
        stateTimestamps.set(key, value);
    }

    @Override
    public void remove(Object key) {
        stateTimestamps.remove(key);
    }

    @Override
    public boolean containsKey(Object key) {
        return stateTimestamps.containsKey(key);
    }

    @Override
    public boolean isEmpty() {
        return stateTimestamps.isEmpty();
    }

    @Override
    public int size() {
        return stateTimestamps.size();
    }

    @Override
    public Set<Object> keys() {
        return stateTimestamps.keySet();
    }
}
