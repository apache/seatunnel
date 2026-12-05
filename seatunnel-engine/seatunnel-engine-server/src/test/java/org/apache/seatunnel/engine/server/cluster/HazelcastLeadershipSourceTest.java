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

package org.apache.seatunnel.engine.server.cluster;

import org.apache.seatunnel.engine.cluster.identity.CoordinatorIdentity;

import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.NodeEngine;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class HazelcastLeadershipSourceTest {

    @Test
    void reportsLeaderWhenTheBoundAddressIsTheMaster() throws Exception {
        NodeEngine nodeEngine = mock(NodeEngine.class);
        Address address = new Address("localhost", 5801);
        when(nodeEngine.getThisAddress()).thenReturn(address);
        when(nodeEngine.getMasterAddress()).thenReturn(address);

        assertTrue(new HazelcastLeadershipSource(nodeEngine, () -> true).isLeader());
    }

    @Test
    void reportsNotLeaderForAnotherMaster() throws Exception {
        NodeEngine nodeEngine = mock(NodeEngine.class);
        when(nodeEngine.getThisAddress()).thenReturn(new Address("localhost", 5801));
        when(nodeEngine.getMasterAddress()).thenReturn(new Address("localhost", 5802));

        assertFalse(new HazelcastLeadershipSource(nodeEngine, () -> true).isLeader());
    }

    @Test
    void followsTheQuorumIdentityWithoutAddingARule() {
        CoordinatorIdentity identity = mock(CoordinatorIdentity.class);
        when(identity.isCoordinator()).thenReturn(true);

        assertTrue(new CoordinatorIdentityLeadershipSource(identity).isLeader());

        when(identity.isCoordinator()).thenReturn(false);
        assertFalse(new CoordinatorIdentityLeadershipSource(identity).isLeader());
    }
}
