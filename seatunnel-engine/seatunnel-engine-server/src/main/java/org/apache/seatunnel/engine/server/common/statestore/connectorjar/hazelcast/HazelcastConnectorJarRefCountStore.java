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

package org.apache.seatunnel.engine.server.common.statestore.connectorjar.hazelcast;

import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.RefCount;
import org.apache.seatunnel.engine.server.common.statestore.connectorjar.ConnectorJarRefCountStore;

import com.hazelcast.map.IMap;

import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;

/**
 * {@link ConnectorJarRefCountStore} backed by a Hazelcast {@link IMap}.
 *
 * <p>Engine code is not expected to reference this class directly; it is created only while the
 * Hazelcast control plane is bootstrapped.
 */
public class HazelcastConnectorJarRefCountStore implements ConnectorJarRefCountStore {

    private final IMap<ConnectorJarIdentifier, RefCount> map;

    public HazelcastConnectorJarRefCountStore(IMap<ConnectorJarIdentifier, RefCount> map) {
        this.map = Objects.requireNonNull(map, "map");
    }

    @Override
    public RefCount get(ConnectorJarIdentifier key) {
        return map.get(key);
    }

    @Override
    public void put(ConnectorJarIdentifier key, RefCount value) {
        map.put(key, value);
    }

    @Override
    public RefCount putIfAbsent(ConnectorJarIdentifier key, RefCount value) {
        return map.putIfAbsent(key, value);
    }

    @Override
    public void remove(ConnectorJarIdentifier key) {
        map.remove(key);
    }

    @Override
    public boolean containsKey(ConnectorJarIdentifier key) {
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
    public RefCount compute(
            ConnectorJarIdentifier key,
            BiFunction<ConnectorJarIdentifier, RefCount, RefCount> remappingFunction) {
        return map.compute(key, remappingFunction);
    }

    @Override
    public Set<Map.Entry<ConnectorJarIdentifier, RefCount>> entrySet() {
        return map.entrySet();
    }

    @Override
    public Collection<RefCount> values() {
        return map.values();
    }
}
