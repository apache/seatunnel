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

package org.apache.seatunnel.engine.server.common.statestore.cleanup.hazelcast;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.map.IMap;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Set;

class HazelcastCleanupStateStoreTest {

    private IMap<String, String> map;
    private HazelcastCleanupStateStore<String, String> store;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        map = Mockito.mock(IMap.class);
        store = new HazelcastCleanupStateStore<>(map);
    }

    @Test
    void readsAndWritesThroughTheMap() {
        Mockito.when(map.get("job")).thenReturn("record");
        Assertions.assertEquals("record", store.get("job"));

        store.put("job", "record");
        Mockito.verify(map).put("job", "record");
    }

    @Test
    void conditionalRemoveOnlyRemovesTheProcessedRecord() {
        Mockito.when(map.remove("job", "record")).thenReturn(true);

        Assertions.assertTrue(store.remove("job", "record"));
    }

    @Test
    void conditionalReplaceKeepsAConcurrentUpdate() {
        Mockito.when(map.replace("job", "old", "new")).thenReturn(false);

        Assertions.assertFalse(store.replace("job", "old", "new"));
    }

    @Test
    void lockAndUnlockGoToTheSameMap() {
        store.lock("job");
        store.unlock("job");

        Mockito.verify(map).lock("job");
        Mockito.verify(map).unlock("job");
    }

    @Test
    void iterationDelegatesToTheMap() {
        Set<Map.Entry<String, String>> entries =
                Collections.singletonMap("job", "record").entrySet();
        Collection<String> values = Collections.singletonList("record");
        Mockito.when(map.entrySet()).thenReturn(entries);
        Mockito.when(map.values()).thenReturn(values);
        Mockito.when(map.isEmpty()).thenReturn(false);
        Mockito.when(map.size()).thenReturn(1);

        Assertions.assertSame(entries, store.entrySet());
        Assertions.assertSame(values, store.values());
        Assertions.assertFalse(store.isEmpty());
        Assertions.assertEquals(1, store.size());
    }
}
