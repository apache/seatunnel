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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.map.IMap;

import java.util.Collections;
import java.util.Set;

class HazelcastStateTimestampStateStoreTest {

    private IMap<Object, Long[]> map;
    private HazelcastStateTimestampStateStore store;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        map = Mockito.mock(IMap.class);
        store = new HazelcastStateTimestampStateStore(map);
    }

    @Test
    void readsAndWritesThroughTheMap() {
        Long[] timestamps = {1L, 2L};
        Mockito.when(map.get(7L)).thenReturn(timestamps);

        Assertions.assertSame(timestamps, store.get(7L));

        store.put(7L, timestamps);
        store.set(7L, timestamps);

        Mockito.verify(map).put(7L, timestamps);
        Mockito.verify(map).set(7L, timestamps);
    }

    @Test
    void conditionalInsertDelegatesToTheMap() {
        Long[] existing = {1L};
        Long[] candidate = {2L};
        Mockito.when(map.putIfAbsent(7L, candidate)).thenReturn(existing);

        Assertions.assertSame(existing, store.putIfAbsent(7L, candidate));
    }

    @Test
    void presenceAndSizeDelegateToTheMap() {
        Mockito.when(map.containsKey(7L)).thenReturn(true);
        Mockito.when(map.isEmpty()).thenReturn(false);
        Mockito.when(map.size()).thenReturn(3);

        Assertions.assertTrue(store.containsKey(7L));
        Assertions.assertFalse(store.isEmpty());
        Assertions.assertEquals(3, store.size());

        store.remove(7L);
        Mockito.verify(map).remove(7L);
    }

    @Test
    void defaultSetFallsBackToPut() {
        Long[] timestamps = {1L};
        StringBuilder path = new StringBuilder();
        HazelcastStateTimestampStateStoreTestRecorder recorder =
                new HazelcastStateTimestampStateStoreTestRecorder(path);

        recorder.set("job", timestamps);

        Assertions.assertEquals("put:job", path.toString());
    }

    /** A non-Hazelcast store relies on the interface default for {@code set}. */
    private static final class HazelcastStateTimestampStateStoreTestRecorder
            implements StateTimestampStateStore {

        private final StringBuilder path;

        private HazelcastStateTimestampStateStoreTestRecorder(StringBuilder path) {
            this.path = path;
        }

        @Override
        public Long[] get(Object key) {
            return null;
        }

        @Override
        public void put(Object key, Long[] value) {
            path.append("put:").append(key);
        }

        @Override
        public Long[] putIfAbsent(Object key, Long[] value) {
            return null;
        }

        @Override
        public void remove(Object key) {}

        @Override
        public boolean containsKey(Object key) {
            return false;
        }

        @Override
        public boolean isEmpty() {
            return true;
        }

        @Override
        public int size() {
            return 0;
        }

        @Override
        public Set<Object> keys() {
            return Collections.emptySet();
        }
    }
}
