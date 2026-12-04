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

package org.apache.seatunnel.engine.server.common.statestore.jar.hazelcast;

import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.RefCount;
import org.apache.seatunnel.engine.server.common.statestore.jar.ConnectorJarRefCountStateStore;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;

import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Connector jar reference count store backed by a Hazelcast {@link IMap}.
 *
 * <p>Every method uses the {@link IMap} operation that the engine called before this store existed,
 * so the counts keep the same distribution, backup and persistence behavior. {@link
 * IMap#entrySet()} and {@link IMap#values()} return copies, which is the snapshot that the store
 * contract requires.
 *
 * <p>The map is resolved by name on each call, not when the store is created, so building the state
 * store bundle does not create it. The first read or write creates it, and metric export is one of
 * those reads.
 */
public class HazelcastConnectorJarRefCountStateStore implements ConnectorJarRefCountStateStore {

    private final HazelcastInstance hazelcastInstance;
    private final String mapName;

    public HazelcastConnectorJarRefCountStateStore(
            HazelcastInstance hazelcastInstance, String mapName) {
        this.hazelcastInstance = Objects.requireNonNull(hazelcastInstance, "hazelcastInstance");
        this.mapName = Objects.requireNonNull(mapName, "mapName");
    }

    @Override
    public RefCount get(ConnectorJarIdentifier identifier) {
        return map().get(identifier);
    }

    @Override
    public void put(ConnectorJarIdentifier identifier, RefCount refCount) {
        map().put(identifier, refCount);
    }

    @Override
    public RefCount putIfAbsent(ConnectorJarIdentifier identifier, RefCount refCount) {
        return map().putIfAbsent(identifier, refCount);
    }

    @Override
    public void remove(ConnectorJarIdentifier identifier) {
        map().remove(identifier);
    }

    @Override
    public boolean containsKey(ConnectorJarIdentifier identifier) {
        return map().containsKey(identifier);
    }

    @Override
    public boolean isEmpty() {
        return map().isEmpty();
    }

    @Override
    public int size() {
        return map().size();
    }

    @Override
    public Set<Map.Entry<ConnectorJarIdentifier, RefCount>> entrySet() {
        return map().entrySet();
    }

    @Override
    public Collection<RefCount> values() {
        return map().values();
    }

    @Override
    public RefCount decrementAndGet(ConnectorJarIdentifier identifier) {
        return map().compute(
                        identifier,
                        (ignored, refCount) -> {
                            if (refCount != null) {
                                refCount.setReferences(refCount.getReferences() - 1);
                            }
                            return refCount;
                        });
    }

    private IMap<ConnectorJarIdentifier, RefCount> map() {
        return hazelcastInstance.getMap(mapName);
    }
}
