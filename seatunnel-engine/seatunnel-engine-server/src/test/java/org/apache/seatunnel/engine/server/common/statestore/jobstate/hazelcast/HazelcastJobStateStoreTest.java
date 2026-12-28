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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.map.IMap;

import java.util.Collections;
import java.util.Set;
import java.util.function.BiFunction;

class HazelcastJobStateStoreTest {

    private IMap<Object, Object> map;
    private HazelcastJobStateStore store;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        map = Mockito.mock(IMap.class);
        store = new HazelcastJobStateStore(map);
    }

    @Test
    void readsAndWritesThroughTheMap() {
        Mockito.when(map.get("job")).thenReturn("RUNNING");

        Assertions.assertEquals("RUNNING", store.get("job"));

        store.put("job", "RUNNING");
        Mockito.verify(map).put("job", "RUNNING");
    }

    @Test
    void setReplacesWithoutReadingThePreviousValue() {
        store.set("job", "FAILED");

        Mockito.verify(map).set("job", "FAILED");
        Mockito.verify(map, Mockito.never()).put("job", "FAILED");
    }

    @Test
    void computeRunsAtomicallyOnTheMap() {
        BiFunction<Object, Object, Object> merge =
                (key, current) -> current == null ? Collections.emptySet() : current;
        Mockito.when(map.compute("stage", merge)).thenReturn("MERGED");

        Assertions.assertEquals("MERGED", store.compute("stage", merge));
        Mockito.verify(map).compute("stage", merge);
    }

    @Test
    void keysExposeTheMapKeySet() {
        Set<Object> keys = Collections.singleton("job");
        Mockito.when(map.keySet()).thenReturn(keys);

        Assertions.assertSame(keys, store.keys());
    }

    @Test
    void membershipQueriesDelegateToTheMap() {
        Mockito.when(map.containsKey("job")).thenReturn(true);
        Mockito.when(map.isEmpty()).thenReturn(false);
        Mockito.when(map.size()).thenReturn(2);

        Assertions.assertTrue(store.containsKey("job"));
        Assertions.assertFalse(store.isEmpty());
        Assertions.assertEquals(2, store.size());

        store.remove("job");
        Mockito.verify(map).remove("job");
    }
}
