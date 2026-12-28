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

import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.map.IMap;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

class HazelcastSlotProfileStateStoreTest {

    private IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> map;
    private HazelcastSlotProfileStateStore store;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        map = Mockito.mock(IMap.class);
        store = new HazelcastSlotProfileStateStore(map);
    }

    @Test
    void readsAndWritesThroughTheMap() {
        PipelineLocation pipeline = new PipelineLocation(1L, 1);
        Map<TaskGroupLocation, SlotProfile> slots = Collections.emptyMap();
        Mockito.when(map.get(pipeline)).thenReturn(slots);

        Assertions.assertSame(slots, store.get(pipeline));

        store.put(pipeline, slots);
        Mockito.verify(map).put(pipeline, slots);
    }

    @Test
    void removalAndMembershipDelegateToTheMap() {
        PipelineLocation pipeline = new PipelineLocation(1L, 1);
        Mockito.when(map.containsKey(pipeline)).thenReturn(true);
        Mockito.when(map.size()).thenReturn(1);
        Mockito.when(map.isEmpty()).thenReturn(false);

        Assertions.assertTrue(store.containsKey(pipeline));
        Assertions.assertEquals(1, store.size());
        Assertions.assertFalse(store.isEmpty());

        store.remove(pipeline);
        Mockito.verify(map).remove(pipeline);
    }

    @Test
    @SuppressWarnings("unchecked")
    void iterationDelegatesToTheMap() {
        Set<Map.Entry<PipelineLocation, Map<TaskGroupLocation, SlotProfile>>> entries =
                Collections.emptySet();
        Mockito.when(map.entrySet()).thenReturn(entries);

        Assertions.assertSame(entries, store.entrySet());

        BiConsumer<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> action =
                Mockito.mock(BiConsumer.class);
        store.forEach(action);
        Mockito.verify(map).forEach(action);
    }
}
