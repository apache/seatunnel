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

package org.apache.seatunnel.engine.cluster.hazelcast;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;

import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;

import java.util.AbstractMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HazelcastMemberMapTest {
    @Test
    void viewSharesAtomicUpdatesAndEntryMutationsWithEngineRegistry() {
        ConcurrentMap<MemberEndpoint, Integer> workers = new ConcurrentHashMap<>();
        HazelcastMemberMap<Integer> legacy = new HazelcastMemberMap<>(workers);
        MemberEndpoint endpoint = new MemberEndpoint("2001:db8::3", 5801);
        Address address = Address.createUnresolvedAddress(endpoint.getHost(), endpoint.getPort());
        workers.put(endpoint, 1);
        assertEquals(1, legacy.get(address).intValue());
        assertEquals(2, legacy.compute(address, (key, value) -> value + 1).intValue());
        assertEquals(2, workers.get(endpoint).intValue());
        assertFalse(legacy.entrySet().remove(new AbstractMap.SimpleEntry<>(address, 1)));

        Iterator<Map.Entry<Address, Integer>> iterator = legacy.entrySet().iterator();
        Map.Entry<Address, Integer> entry = iterator.next();
        assertEquals(address, entry.getKey());
        assertEquals(2, entry.setValue(4).intValue());
        assertEquals(4, workers.get(endpoint).intValue());
        iterator.remove();
        assertTrue(workers.isEmpty());

        legacy.putIfAbsent(address, 5);
        assertTrue(legacy.remove(address, 5));
        assertTrue(workers.isEmpty());
    }
}
