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

package org.apache.seatunnel.engine.server.common.statestore.slot.hazelcast;

import org.apache.seatunnel.engine.server.common.statestore.slot.SlotProfileStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import com.hazelcast.map.IMap;

import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * {@link SlotProfileStateStore} backed by a Hazelcast {@link IMap}.
 *
 * <p>Engine code is not expected to reference this class directly; it is created only while the
 * Hazelcast control plane is bootstrapped.
 */
public class HazelcastSlotProfileStateStore implements SlotProfileStateStore {

    private final IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> map;

    public HazelcastSlotProfileStateStore(
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> map) {
        this.map = Objects.requireNonNull(map, "map");
    }

    @Override
    public Map<TaskGroupLocation, SlotProfile> get(PipelineLocation key) {
        return map.get(key);
    }

    @Override
    public void put(PipelineLocation key, Map<TaskGroupLocation, SlotProfile> value) {
        map.put(key, value);
    }

    @Override
    public Map<TaskGroupLocation, SlotProfile> putIfAbsent(
            PipelineLocation key, Map<TaskGroupLocation, SlotProfile> value) {
        return map.putIfAbsent(key, value);
    }

    @Override
    public void remove(PipelineLocation key) {
        map.remove(key);
    }

    @Override
    public boolean containsKey(PipelineLocation key) {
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
    public Set<Map.Entry<PipelineLocation, Map<TaskGroupLocation, SlotProfile>>> entrySet() {
        return map.entrySet();
    }

    @Override
    public Collection<Map<TaskGroupLocation, SlotProfile>> values() {
        return map.values();
    }

    @Override
    public void forEach(BiConsumer<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> action) {
        map.forEach(action);
    }
}
