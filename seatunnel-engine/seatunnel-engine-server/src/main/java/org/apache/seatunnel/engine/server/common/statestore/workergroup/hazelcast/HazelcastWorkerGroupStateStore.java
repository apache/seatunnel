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

package org.apache.seatunnel.engine.server.common.statestore.workergroup.hazelcast;

import org.apache.seatunnel.engine.server.common.statestore.workergroup.WorkerGroupStateStore;

import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * Hazelcast-backed implementation of {@link WorkerGroupStateStore}.
 *
 * <p>The definition is kept in an IMap, next to the job state. It is replicated to the IMap
 * backups, and written to the external storage when IMap persistence covers the map name.
 *
 * <p>Each version is stored under its own key, the version number, and the definition in effect is
 * the entry with the highest key. An entry is never overwritten, so which definition is the latest
 * does not depend on the order in which the external storage restores two writes of one key: the
 * file storage orders them by a millisecond timestamp, and the older of two writes made within the
 * same millisecond can come back after every node has stopped. For the same reason a write of a
 * previous master that arrives late cannot replace what the new master stored.
 *
 * <p>The map is looked up on first use. A cluster that does not use worker groups never creates it,
 * and so does not pay for loading one more map after a restart.
 */
@Slf4j
public class HazelcastWorkerGroupStateStore implements WorkerGroupStateStore {

    private final Supplier<IMap<Long, String>> definitionMapSupplier;

    private volatile IMap<Long, String> definitionMap;

    public HazelcastWorkerGroupStateStore(Supplier<IMap<Long, String>> definitionMapSupplier) {
        this.definitionMapSupplier =
                Objects.requireNonNull(definitionMapSupplier, "definitionMapSupplier");
    }

    @Override
    public NavigableMap<Long, String> readAll() {
        NavigableMap<Long, String> stored = new TreeMap<>();
        for (Map.Entry<Long, String> entry : definitionMap().entrySet()) {
            stored.put(entry.getKey(), entry.getValue());
        }
        return stored;
    }

    @Override
    public boolean writeIfAbsent(long version, String definition) {
        Objects.requireNonNull(definition, "definition");
        // The entry is created by the map member that owns the key and only if there is none, so
        // of two nodes that store the same version one is told that it came second. Nothing is
        // removed, so a write that fails leaves every version that was stored before in place.
        String stored = definitionMap().putIfAbsent(version, definition);
        // The same document under the same version counts as stored. Hazelcast repeats a call
        // when the member that executed it leaves before it answered, and the repeated call then
        // finds the document of its first attempt. Two nodes that store the same document under
        // one version are not told apart this way: both go on with the same definition.
        return stored == null || stored.equals(definition);
    }

    @Override
    public void removeVersionsBelow(long version) {
        IMap<Long, String> map = definitionMap();
        try {
            for (Long stored : map.keySet()) {
                if (stored < version) {
                    map.delete(stored);
                }
            }
        } catch (RuntimeException e) {
            log.warn(
                    "Worker group definition versions below {} could not be removed from map "
                            + "'{}'. They are removed by the next change.",
                    version,
                    map.getName(),
                    e);
        }
    }

    private IMap<Long, String> definitionMap() {
        IMap<Long, String> map = definitionMap;
        if (map == null) {
            synchronized (this) {
                map = definitionMap;
                if (map == null) {
                    map = definitionMapSupplier.get();
                    definitionMap = map;
                }
            }
        }
        return map;
    }
}
