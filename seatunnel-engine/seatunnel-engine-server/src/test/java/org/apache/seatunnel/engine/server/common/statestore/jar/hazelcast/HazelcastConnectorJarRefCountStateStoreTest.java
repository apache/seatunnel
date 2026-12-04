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
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.core.job.RefCount;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HazelcastConnectorJarRefCountStateStoreTest {

    private static HazelcastInstance hazelcastInstance;

    @BeforeAll
    static void beforeAll() {
        Config config = new Config();
        config.setClusterName("HazelcastConnectorJarRefCountStateStoreTest-" + System.nanoTime());
        hazelcastInstance = Hazelcast.newHazelcastInstance(config);
    }

    @AfterAll
    static void afterAll() {
        if (hazelcastInstance != null) {
            hazelcastInstance.shutdown();
        }
    }

    @Test
    void mapShouldNotBeCreatedBeforeFirstUse() {
        String mapName = "jar-ref-count-lazy";
        HazelcastConnectorJarRefCountStateStore store =
                new HazelcastConnectorJarRefCountStateStore(hazelcastInstance, mapName);

        assertFalse(mapExists(mapName));

        store.put(identifier("a.jar"), refCount(1L));

        assertTrue(mapExists(mapName));
    }

    @Test
    void putShouldWriteToBackingMap() {
        String mapName = "jar-ref-count-put";
        IMap<ConnectorJarIdentifier, RefCount> iMap = hazelcastInstance.getMap(mapName);
        HazelcastConnectorJarRefCountStateStore store =
                new HazelcastConnectorJarRefCountStateStore(hazelcastInstance, mapName);
        ConnectorJarIdentifier identifier = identifier("a.jar");

        assertNull(store.get(identifier));
        assertFalse(store.containsKey(identifier));
        assertEquals(refCount(5L), store.getOrDefault(identifier, refCount(5L)));

        store.put(identifier, refCount(1L));
        store.put(identifier, refCount(2L));

        assertEquals(refCount(2L), store.get(identifier));
        assertTrue(store.containsKey(identifier));
        assertEquals(refCount(2L), store.getOrDefault(identifier, refCount(5L)));
        assertEquals(refCount(2L), iMap.get(identifier));
    }

    @Test
    void getShouldReadValueWrittenToBackingMap() {
        String mapName = "jar-ref-count-get";
        IMap<ConnectorJarIdentifier, RefCount> iMap = hazelcastInstance.getMap(mapName);
        HazelcastConnectorJarRefCountStateStore store =
                new HazelcastConnectorJarRefCountStateStore(hazelcastInstance, mapName);
        ConnectorJarIdentifier identifier = identifier("a.jar");

        iMap.put(identifier, refCount(7L));

        assertEquals(refCount(7L), store.get(identifier));
        assertTrue(store.containsKey(identifier));
    }

    @Test
    void putIfAbsentShouldKeepExistingValue() {
        HazelcastConnectorJarRefCountStateStore store =
                new HazelcastConnectorJarRefCountStateStore(
                        hazelcastInstance, "jar-ref-count-put-if-absent");
        ConnectorJarIdentifier identifier = identifier("a.jar");

        assertNull(store.putIfAbsent(identifier, refCount(1L)));
        assertEquals(refCount(1L), store.putIfAbsent(identifier, refCount(2L)));
        assertEquals(refCount(1L), store.get(identifier));
    }

    @Test
    void removeShouldDeleteKey() {
        String mapName = "jar-ref-count-remove";
        IMap<ConnectorJarIdentifier, RefCount> iMap = hazelcastInstance.getMap(mapName);
        HazelcastConnectorJarRefCountStateStore store =
                new HazelcastConnectorJarRefCountStateStore(hazelcastInstance, mapName);
        ConnectorJarIdentifier identifier = identifier("a.jar");

        store.put(identifier, refCount(1L));
        store.remove(identifier);
        store.remove(identifier("missing.jar"));

        assertNull(store.get(identifier));
        assertFalse(iMap.containsKey(identifier));
    }

    @Test
    void sizeAndIterationShouldCoverAllEntries() {
        HazelcastConnectorJarRefCountStateStore store =
                new HazelcastConnectorJarRefCountStateStore(
                        hazelcastInstance, "jar-ref-count-iteration");

        assertTrue(store.isEmpty());
        assertEquals(0, store.size());
        assertTrue(store.entrySet().isEmpty());
        assertTrue(store.values().isEmpty());

        store.put(identifier("a.jar"), refCount(1L));
        store.put(identifier("b.jar"), refCount(2L));

        assertFalse(store.isEmpty());
        assertEquals(2, store.size());

        Map<ConnectorJarIdentifier, RefCount> entries = new HashMap<>();
        for (Map.Entry<ConnectorJarIdentifier, RefCount> entry : store.entrySet()) {
            entries.put(entry.getKey(), entry.getValue());
        }
        Map<ConnectorJarIdentifier, RefCount> expectedEntries = new HashMap<>();
        expectedEntries.put(identifier("a.jar"), refCount(1L));
        expectedEntries.put(identifier("b.jar"), refCount(2L));
        assertEquals(expectedEntries, entries);

        List<Long> references = new ArrayList<>();
        for (RefCount refCount : store.values()) {
            references.add(refCount.getReferences());
        }
        references.sort(Long::compareTo);
        assertEquals(Arrays.asList(1L, 2L), references);
    }

    @Test
    void decrementAndGetShouldLowerExistingCount() {
        String mapName = "jar-ref-count-decrement";
        IMap<ConnectorJarIdentifier, RefCount> iMap = hazelcastInstance.getMap(mapName);
        HazelcastConnectorJarRefCountStateStore store =
                new HazelcastConnectorJarRefCountStateStore(hazelcastInstance, mapName);
        ConnectorJarIdentifier identifier = identifier("a.jar");

        store.put(identifier, refCount(2L));

        assertEquals(refCount(1L), store.decrementAndGet(identifier));
        assertEquals(refCount(1L), store.get(identifier));

        // A jar whose count has dropped to zero stays tracked until the cleanup task removes it.
        assertEquals(refCount(0L), store.decrementAndGet(identifier));
        assertEquals(refCount(0L), iMap.get(identifier));
    }

    @Test
    void decrementAndGetShouldKeepAbsentJarAbsent() {
        HazelcastConnectorJarRefCountStateStore store =
                new HazelcastConnectorJarRefCountStateStore(
                        hazelcastInstance, "jar-ref-count-decrement-absent");
        ConnectorJarIdentifier identifier = identifier("missing.jar");

        assertNull(store.decrementAndGet(identifier));
        assertFalse(store.containsKey(identifier));
    }

    @Test
    void decrementAndGetShouldNotStopAtZero() {
        HazelcastConnectorJarRefCountStateStore store =
                new HazelcastConnectorJarRefCountStateStore(
                        hazelcastInstance, "jar-ref-count-decrement-at-zero");
        ConnectorJarIdentifier identifier = identifier("a.jar");

        store.put(identifier, refCount(0L));

        // The count has no lower bound, so a release without a matching use leaves it negative.
        assertEquals(refCount(-1L), store.decrementAndGet(identifier));
        assertEquals(refCount(-1L), store.get(identifier));
    }

    @Test
    void entrySetAndValuesShouldBeSnapshots() {
        HazelcastConnectorJarRefCountStateStore store =
                new HazelcastConnectorJarRefCountStateStore(
                        hazelcastInstance, "jar-ref-count-snapshot");
        store.put(identifier("a.jar"), refCount(0L));
        store.put(identifier("b.jar"), refCount(0L));

        Set<Map.Entry<ConnectorJarIdentifier, RefCount>> entries = store.entrySet();
        Collection<RefCount> values = store.values();

        // The cleanup task removes unused jars from the store while it iterates over the entries.
        int visited = 0;
        for (Map.Entry<ConnectorJarIdentifier, RefCount> entry : entries) {
            store.remove(entry.getKey());
            visited++;
        }

        assertEquals(2, visited);
        assertTrue(store.isEmpty());
        assertEquals(2, entries.size());
        assertEquals(2, values.size());
    }

    private static ConnectorJarIdentifier identifier(String fileName) {
        return new ConnectorJarIdentifier(
                ConnectorJarType.CONNECTOR_PLUGIN_JAR, fileName, "/tmp/" + fileName);
    }

    private static RefCount refCount(long references) {
        RefCount refCount = new RefCount();
        refCount.setReferences(references);
        return refCount;
    }

    private static boolean mapExists(String mapName) {
        return hazelcastInstance.getDistributedObjects().stream()
                .anyMatch(distributedObject -> mapName.equals(distributedObject.getName()));
    }
}
