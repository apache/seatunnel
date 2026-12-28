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

package org.apache.seatunnel.engine.server.common.statestore.jobinfo.hazelcast;

import org.apache.seatunnel.engine.core.job.JobInfo;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.map.IMap;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Set;

class HazelcastJobInfoStateStoreTest {

    private IMap<Long, JobInfo> map;
    private HazelcastJobInfoStateStore store;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        map = Mockito.mock(IMap.class);
        store = new HazelcastJobInfoStateStore(map);
    }

    @Test
    void readsAndWritesThroughTheMap() {
        JobInfo info = Mockito.mock(JobInfo.class);
        Mockito.when(map.get(1L)).thenReturn(info);

        Assertions.assertSame(info, store.get(1L));

        store.put(1L, info);
        Mockito.verify(map).put(1L, info);
    }

    @Test
    void conditionalRemoveOnlyRemovesTheExpectedRecord() {
        JobInfo info = Mockito.mock(JobInfo.class);
        Mockito.when(map.remove(1L, info)).thenReturn(true);

        Assertions.assertTrue(store.remove(1L, info));
        Mockito.verify(map, Mockito.never()).remove(1L);
    }

    @Test
    void iterationAndMembershipDelegateToTheMap() {
        Set<Map.Entry<Long, JobInfo>> entries = Collections.emptySet();
        Collection<JobInfo> values = Collections.emptyList();
        Mockito.when(map.entrySet()).thenReturn(entries);
        Mockito.when(map.values()).thenReturn(values);
        Mockito.when(map.containsKey(1L)).thenReturn(true);
        Mockito.when(map.size()).thenReturn(3);
        Mockito.when(map.isEmpty()).thenReturn(false);

        Assertions.assertSame(entries, store.entrySet());
        Assertions.assertSame(values, store.values());
        Assertions.assertTrue(store.containsKey(1L));
        Assertions.assertEquals(3, store.size());
        Assertions.assertFalse(store.isEmpty());
    }
}
