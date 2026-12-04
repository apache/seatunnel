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

package org.apache.seatunnel.engine.server.common.statestore.finished.hazelcast;

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.master.JobHistoryService.JobState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import com.hazelcast.core.EntryEvent;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryExpiredListener;

import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

class HazelcastFinishedJobStoreTest {

    private IMap<Long, String> map;
    private HazelcastFinishedJobStore<String> store;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        map = Mockito.mock(IMap.class);
        store = new HazelcastFinishedJobStore<>(map);
    }

    @Test
    void storedRecordsCarryTheExpiry() {
        store.putWithExpiry(7L, "record", 30);

        Mockito.verify(map).put(7L, "record", 30, TimeUnit.MINUTES);
    }

    @Test
    void computeIfAbsentReturnsTheStoredValue() {
        Mockito.when(map.computeIfAbsent(Mockito.eq(7L), Mockito.any())).thenReturn("record");

        Assertions.assertEquals("record", store.computeIfAbsent(7L, key -> "initial"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void expiryListenerReceivesTheKeyAndExpiredValue() {
        UUID registrationId = UUID.randomUUID();
        Mockito.when(
                        map.addEntryListener(
                                Mockito.any(EntryExpiredListener.class), Mockito.eq(true)))
                .thenReturn(registrationId);

        AtomicReference<String> expired = new AtomicReference<>();
        UUID returned = store.addExpiryListener((key, value) -> expired.set(key + "=" + value));
        Assertions.assertEquals(registrationId, returned);

        ArgumentCaptor<EntryExpiredListener<Long, String>> captor =
                ArgumentCaptor.forClass(EntryExpiredListener.class);
        Mockito.verify(map).addEntryListener(captor.capture(), Mockito.eq(true));

        EntryEvent<Long, String> event = Mockito.mock(EntryEvent.class);
        Mockito.when(event.getKey()).thenReturn(7L);
        Mockito.when(event.getOldValue()).thenReturn("record");
        captor.getValue().entryExpired(event);

        Assertions.assertEquals("7=record", expired.get());
    }

    @Test
    void removingTheListenerIsBestEffort() {
        UUID registrationId = UUID.randomUUID();

        store.removeExpiryListener(registrationId);
        store.removeExpiryListener(null);

        Mockito.verify(map).removeEntryListener(registrationId);
        Mockito.verify(map, Mockito.times(1)).removeEntryListener(Mockito.any(UUID.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void statusCountsUseTheMemberAggregator() {
        IMap<Long, JobState> stateMap = Mockito.mock(IMap.class);
        HazelcastFinishedJobStateStore stateStore = new HazelcastFinishedJobStateStore(stateMap);
        Map<JobStatus, Long> counts = Collections.singletonMap(JobStatus.FINISHED, 2L);
        Mockito.when(stateMap.<Map<JobStatus, Long>>aggregate(Mockito.any())).thenReturn(counts);

        Assertions.assertSame(counts, stateStore.countByStatus(Collections.singleton(1L)));
    }
}
