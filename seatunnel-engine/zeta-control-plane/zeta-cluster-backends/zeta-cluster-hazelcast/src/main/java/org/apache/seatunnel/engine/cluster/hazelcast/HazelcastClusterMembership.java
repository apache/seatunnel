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

import org.apache.seatunnel.engine.cluster.ClusterMembership;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.spi.impl.NodeEngine;

import java.util.List;
import java.util.stream.Collectors;

/** Reads membership from the already-running member used by the engine. */
public class HazelcastClusterMembership implements ClusterMembership {
    private final NodeEngine node;

    /** @param node the local member whose live view is inspected by each call */
    public HazelcastClusterMembership(NodeEngine node) {
        this.node = node;
    }

    @Override
    public MemberEndpoint localEndpoint() {
        return endpoint(node.getThisAddress());
    }

    @Override
    public MemberEndpoint coordinatorEndpoint() {
        Address coordinator = node.getMasterAddress();
        return coordinator == null ? null : endpoint(coordinator);
    }

    @Override
    public List<MemberEndpoint> memberEndpoints() {
        return node.getClusterService().getMembers().stream()
                .map(Member::getAddress)
                .map(HazelcastClusterMembership::endpoint)
                .collect(Collectors.toList());
    }

    @Override
    public boolean containsMember(String host, int port) {
        return node.getClusterService().getMember(Address.createUnresolvedAddress(host, port))
                != null;
    }

    /** Converts a legacy node address without performing hostname resolution. */
    public static MemberEndpoint endpoint(Address address) {
        return new MemberEndpoint(address.getHost(), address.getPort());
    }
    /** Restores the legacy wire address using the literal advertised host and port. */
    public static Address address(MemberEndpoint endpoint) {
        return Address.createUnresolvedAddress(endpoint.getHost(), endpoint.getPort());
    }
}
