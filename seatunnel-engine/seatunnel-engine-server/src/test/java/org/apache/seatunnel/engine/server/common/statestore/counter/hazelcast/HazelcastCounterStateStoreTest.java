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

package org.apache.seatunnel.engine.server.common.statestore.counter.hazelcast;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HazelcastCounterStateStoreTest {

    private static HazelcastInstance hazelcastInstance;

    @BeforeAll
    static void beforeAll() {
        Config config = new Config();
        config.setClusterName("HazelcastCounterStateStoreTest-" + System.nanoTime());
        hazelcastInstance = Hazelcast.newHazelcastInstance(config);
    }

    @AfterAll
    static void afterAll() {
        if (hazelcastInstance != null) {
            hazelcastInstance.shutdown();
        }
    }

    @Test
    void absentCounterShouldStayAbsent() {
        IMap<String, Long> iMap = hazelcastInstance.getMap("counter-state-store-absent");
        iMap.clear();
        HazelcastCounterStateStore<String> store = new HazelcastCounterStateStore<>(iMap);

        assertNull(store.get("missing"));
        assertNull(store.incrementAndGet("missing"));
        assertNull(store.addAndGet("missing", 3L));
        assertFalse(iMap.containsKey("missing"));
    }

    @Test
    void initializeIfAbsentShouldOnlySucceedOnce() {
        IMap<String, Long> iMap = hazelcastInstance.getMap("counter-state-store-initialize");
        iMap.clear();
        HazelcastCounterStateStore<String> store = new HazelcastCounterStateStore<>(iMap);

        assertTrue(store.initializeIfAbsent("counter", 1L));
        assertFalse(store.initializeIfAbsent("counter", 99L));
        assertEquals(1L, store.get("counter"));
    }

    @Test
    void incrementAndGetShouldAdvanceExistingCounter() {
        IMap<String, Long> iMap = hazelcastInstance.getMap("counter-state-store-increment");
        iMap.clear();
        HazelcastCounterStateStore<String> store = new HazelcastCounterStateStore<>(iMap);

        store.set("counter", 7L);

        assertEquals(8L, store.incrementAndGet("counter"));
        assertEquals(8L, store.get("counter"));
    }

    @Test
    void addAndGetShouldAdvanceExistingCounterByDelta() {
        IMap<String, Long> iMap = hazelcastInstance.getMap("counter-state-store-add");
        iMap.clear();
        HazelcastCounterStateStore<String> store = new HazelcastCounterStateStore<>(iMap);

        store.set("counter", 7L);

        assertEquals(12L, store.addAndGet("counter", 5L));
        assertEquals(12L, store.get("counter"));
    }

    @Test
    void removeByKeyPrefixShouldRemoveOnlyTheKeysCarryingThePrefix() {
        IMap<String, Long> iMap = hazelcastInstance.getMap("counter-state-store-remove-by-prefix");
        iMap.clear();
        HazelcastCounterStateStore<String> store = new HazelcastCounterStateStore<>(iMap);
        store.set("v1:1:0:2:SINK:total", 10L);
        store.set("v1:1:0:2:SINK:error", 1L);
        store.set("v1:1:0:3:TRANSFORM:total", 5L);
        // A sibling pipeline of the same job and two other jobs: one whose id merely starts with
        // the same digits and one that shares the action id. None of them carries the prefix.
        store.set("v1:1:1:2:SINK:total", 7L);
        store.set("v1:10:0:2:SINK:total", 7L);
        store.set("v1:2:0:2:SINK:total", 7L);

        store.removeByKeyPrefix("v1:1:0:");

        assertNull(store.get("v1:1:0:2:SINK:total"));
        assertNull(store.get("v1:1:0:2:SINK:error"));
        assertNull(store.get("v1:1:0:3:TRANSFORM:total"));
        assertEquals(7L, store.get("v1:1:1:2:SINK:total"));
        assertEquals(7L, store.get("v1:10:0:2:SINK:total"));
        assertEquals(7L, store.get("v1:2:0:2:SINK:total"));
        assertEquals(3, iMap.size());
    }

    @Test
    void removeByKeyPrefixShouldMatchPatternCharactersLiterally() {
        IMap<String, Long> iMap =
                hazelcastInstance.getMap("counter-state-store-remove-by-literal-prefix");
        iMap.clear();
        HazelcastCounterStateStore<String> store = new HazelcastCounterStateStore<>(iMap);
        // '%' and '_' are pattern characters for LIKE; a prefix must not turn into a pattern.
        store.set("v1:1:0:a_b%:total", 1L);
        store.set("v1:1:0:axbxx:total", 1L);

        store.removeByKeyPrefix("v1:1:0:a_");

        assertNull(store.get("v1:1:0:a_b%:total"));
        assertEquals(1L, store.get("v1:1:0:axbxx:total"));
    }

    @Test
    void removeByKeyPrefixOfAnAbsentScopeShouldChangeNothing() {
        IMap<String, Long> iMap = hazelcastInstance.getMap("counter-state-store-remove-absent");
        iMap.clear();
        HazelcastCounterStateStore<String> store = new HazelcastCounterStateStore<>(iMap);
        store.set("v1:1:0:2:SINK:total", 10L);

        store.removeByKeyPrefix("v1:9:9:");

        assertEquals(10L, store.get("v1:1:0:2:SINK:total"));
        assertEquals(1, iMap.size());
    }

    @Test
    void exclusiveUpperBoundShouldEndTheRangeRightAfterThePrefix() {
        assertEquals("ac", HazelcastCounterStateStore.exclusiveUpperBound("ab"));
        assertEquals("v1:1:0;", HazelcastCounterStateStore.exclusiveUpperBound("v1:1:0:"));
        // A maximal trailing code unit cannot be incremented: the one before it is, so that no
        // string starting with the prefix lies beyond the bound.
        assertEquals("b", HazelcastCounterStateStore.exclusiveUpperBound("a\uFFFF"));
        // Nothing can follow a prefix made of maximal code units: the range is open upwards.
        assertNull(HazelcastCounterStateStore.exclusiveUpperBound("\uFFFF\uFFFF"));
    }
}
