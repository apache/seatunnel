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
package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.engine.server.MemberVersionCheck;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;

import java.net.UnknownHostException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

class WorkerPlacementTest {

    @Test
    void testDrainingWorkerIsLeftOut() throws UnknownHostException {
        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        add(workers, 5801, "3.3.0", false);
        add(workers, 5802, "3.3.0", true);

        Assertions.assertEquals(Set.of(5801), ports(WorkerPlacement.eligible(workers, "3.3.0")));
    }

    @Test
    void testWorkersOfTheMasterVersionArePreferred() throws UnknownHostException {
        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        add(workers, 5801, "3.2.0", false);
        add(workers, 5802, "3.3.0", false);
        add(workers, 5803, "3.3.0", false);

        Assertions.assertEquals(
                Set.of(5802, 5803), ports(WorkerPlacement.eligible(workers, "3.3.0")));
    }

    @Test
    void testOtherVersionsAreUsedWhileNoWorkerIsOnTheMasterVersion() throws UnknownHostException {
        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        add(workers, 5801, "3.2.0", false);
        add(workers, 5802, "3.2.1", false);

        Assertions.assertEquals(
                Set.of(5801, 5802), ports(WorkerPlacement.eligible(workers, "3.3.0")));
    }

    @Test
    void testDrainingWorkerOfTheMasterVersionDoesNotCountAsOne() throws UnknownHostException {
        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        add(workers, 5801, "3.2.0", false);
        add(workers, 5802, "3.3.0", true);

        Assertions.assertEquals(Set.of(5801), ports(WorkerPlacement.eligible(workers, "3.3.0")));
    }

    @Test
    void testVersionIsNotComparedWhenTheMasterReportsNone() throws UnknownHostException {
        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        add(workers, 5801, "3.2.0", false);
        add(workers, 5802, null, false);
        add(workers, 5803, "3.3.0", true);

        Assertions.assertEquals(Set.of(5801, 5802), ports(WorkerPlacement.eligible(workers, null)));
    }

    @Test
    void testWorkerWithoutAttributesIsEligible() throws UnknownHostException {
        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        Address address = new Address("127.0.0.1", 5801);
        workers.put(address, new WorkerProfile(address));

        Assertions.assertEquals(Set.of(5801), ports(WorkerPlacement.eligible(workers, "3.3.0")));
        Assertions.assertFalse(WorkerPlacement.isDraining(workers.get(address)));
    }

    private static void add(
            ConcurrentMap<Address, WorkerProfile> workers,
            int port,
            String version,
            boolean draining)
            throws UnknownHostException {
        Address address = new Address("127.0.0.1", port);
        WorkerProfile profile = new WorkerProfile(address);
        Map<String, String> attributes = new HashMap<>();
        if (version != null) {
            attributes.put(MemberVersionCheck.VERSION_ATTRIBUTE, version);
        }
        if (draining) {
            attributes.put(WorkerPlacement.DRAINING_ATTRIBUTE, "true");
        }
        profile.setAttributes(attributes);
        workers.put(address, profile);
    }

    private static Set<Integer> ports(Map<Address, WorkerProfile> workers) {
        Set<Integer> ports = new HashSet<>();
        workers.keySet().forEach(address -> ports.add(address.getPort()));
        return ports;
    }
}
