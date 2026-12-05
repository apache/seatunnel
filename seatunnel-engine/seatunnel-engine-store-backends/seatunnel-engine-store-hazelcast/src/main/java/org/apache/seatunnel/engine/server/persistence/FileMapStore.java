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

package org.apache.seatunnel.engine.server.persistence;

import org.apache.seatunnel.shade.com.google.common.collect.Maps;

import org.apache.seatunnel.engine.common.utils.FactoryDiscovery;
import org.apache.seatunnel.engine.imap.storage.api.ExpirableValue;
import org.apache.seatunnel.engine.imap.storage.api.IMapStorage;
import org.apache.seatunnel.engine.imap.storage.api.IMapStorageFactory;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.EntryLoader.MetadataAwareValue;
import com.hazelcast.map.EntryStore;
import com.hazelcast.map.MapLoaderLifecycleSupport;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.function.UnaryOperator;

/**
 * Persists engine IMaps to {@link IMapStorage}.
 *
 * <p>It is an {@link EntryStore} so that Hazelcast passes the expiration time of every stored
 * entry. Hazelcast does not delete an entry from the map store when it expires, so the expiration
 * time is stored with the entry and handed back on load; otherwise an entry put with a TTL would be
 * loaded again after a restart and never expire.
 *
 * <p>The auxiliary observability maps, {@link EngineStateStoreNames#RUNNING_JOB_METRICS} and {@link
 * EngineStateStoreNames#CHECKPOINT_MONITOR}, are never persisted, whatever the map-store config.
 */
@Slf4j
public class FileMapStore implements EntryStore<Object, Object>, MapLoaderLifecycleSupport {
    private static final TaskLocationMapFormat TASK_LOCATIONS =
            ServiceLoader.load(TaskLocationMapFormat.class, FileMapStore.class.getClassLoader())
                    .findFirst()
                    .orElseGet(() -> new TaskLocationMapFormat() {});

    private IMapStorage mapStorage;

    @Override
    public void init(HazelcastInstance hazelcastInstance, Properties properties, String mapName) {
        if (isAuxiliaryObservabilityMap(mapName)) {
            this.mapStorage = NoOpMapStorage.INSTANCE;
            log.info(
                    "Skip persistence for map '{}' because it holds auxiliary observability state "
                            + "and should not write to persistent IMAP storage.",
                    mapName);
            return;
        }

        Map<String, Object> initMap = new HashMap<>(Maps.fromProperties(properties));
        String storageType = (String) initMap.get("type");
        try {
            this.mapStorage =
                    FactoryDiscovery.discoverFactory(
                                    Thread.currentThread().getContextClassLoader(),
                                    IMapStorageFactory.class,
                                    storageType)
                            .create(initMap);
        } catch (RuntimeException e) {
            log.error(
                    "Failed to initialize IMap storage for map '{}', type='{}'. "
                            + "Cluster state will NOT be persisted.",
                    mapName,
                    storageType,
                    e);
            throw e;
        }
    }

    @Override
    public void destroy() {
        mapStorage.destroy(false);
    }

    @Override
    public void store(Object key, MetadataAwareValue<Object> value) {
        mapStorage.store(key, persistedValue(value.getValue()), value.getExpirationTime());
    }

    @Override
    public void storeAll(Map<Object, MetadataAwareValue<Object>> map) {
        Map<Object, ExpirableValue> values = new HashMap<>(map.size());
        map.forEach(
                (key, value) ->
                        values.put(
                                key,
                                new ExpirableValue(
                                        persistedValue(value.getValue()),
                                        value.getExpirationTime())));
        mapStorage.storeAllWithExpirationTime(values);
    }

    private static Object persistedValue(Object value) {
        Object converted = taskSet(value, TASK_LOCATIONS::persisted);
        // The released Protostuff runtime drops the elements of a root HashSet. Its
        // unmodifiable-set schema preserves the elements and is readable by 3.1.0.
        return converted == value ? value : Collections.unmodifiableSet((Set<?>) converted);
    }

    /** The WAL uses released task classes, while map values use their identified wire encoding. */
    private static Object taskSet(Object value, UnaryOperator<TaskLocation> convert) {
        if (!(value instanceof Set)) {
            return value;
        }
        Set<?> tasks = (Set<?>) value;
        if (tasks.stream().noneMatch(TaskLocation.class::isInstance)) {
            return value;
        }
        Set<Object> converted = new HashSet<>(tasks.size());
        for (Object entry : tasks) {
            converted.add(
                    entry instanceof TaskLocation ? convert.apply((TaskLocation) entry) : entry);
        }
        return converted;
    }

    @Override
    public void delete(Object key) {
        mapStorage.delete(key);
    }

    @Override
    public void deleteAll(Collection<Object> keys) {
        mapStorage.deleteAll(keys);
    }

    @SneakyThrows
    @Override
    public MetadataAwareValue<Object> load(Object key) {
        return null;
    }

    /**
     * Loads the requested keys with the expiration times they were stored with, so entries put with
     * a TTL keep expiring after a restart. Keys that are missing or already expired are left out,
     * and Hazelcast does not load them.
     */
    @SneakyThrows
    @Override
    public Map<Object, MetadataAwareValue<Object>> loadAll(Collection<Object> keys) {
        Map<Object, ExpirableValue> allMap = mapStorage.loadAllWithExpirationTime();
        Map<Object, MetadataAwareValue<Object>> retMap = new HashMap<>();
        keys.forEach(
                key -> {
                    ExpirableValue value = allMap.get(key);
                    if (value != null) {
                        retMap.put(
                                key,
                                new MetadataAwareValue<>(
                                        taskSet(value.getValue(), TASK_LOCATIONS::memberKey),
                                        value.getExpirationTime()));
                    }
                });

        return Collections.unmodifiableMap(retMap);
    }

    @Override
    public Iterable<Object> loadAllKeys() {
        return mapStorage.loadAllKeys();
    }

    /**
     * Returns whether the map only holds observability state that nothing on the recovery path
     * reads. Running jobs refill these maps after a restart: workers report runtime metrics again,
     * and the checkpoint monitor records the next checkpoint. Persisting them only grows the
     * append-only storage; the checkpoint monitor alone rewrites a job's whole overview on every
     * checkpoint trigger, subtask acknowledgement and completion.
     */
    private static boolean isAuxiliaryObservabilityMap(String mapName) {
        return EngineStateStoreNames.RUNNING_JOB_METRICS.equals(mapName)
                || EngineStateStoreNames.CHECKPOINT_MONITOR.equals(mapName);
    }

    private static final class NoOpMapStorage implements IMapStorage {
        private static final NoOpMapStorage INSTANCE = new NoOpMapStorage();

        @Override
        public void initialize(Map<String, Object> properties) {
            // no-op
        }

        @Override
        public boolean store(Object key, Object value) {
            return true;
        }

        @Override
        public Set<Object> storeAll(Map<Object, Object> map) {
            return Collections.emptySet();
        }

        @Override
        public boolean delete(Object key) {
            return true;
        }

        @Override
        public Set<Object> deleteAll(Collection<Object> keys) {
            return Collections.emptySet();
        }

        @Override
        public Map<Object, Object> loadAll() {
            return Collections.emptyMap();
        }

        @Override
        public Set<Object> loadAllKeys() {
            return Collections.emptySet();
        }

        @Override
        public void destroy(boolean deleteAllFileFlag) {
            // no-op
        }
    }
}
