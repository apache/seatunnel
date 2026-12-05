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

import com.hazelcast.cluster.Address;

import java.net.UnknownHostException;

/** Converts between cluster endpoints and the member addresses carried by the 3.1 protocol. */
public final class HazelcastMemberEndpoints {
    private HazelcastMemberEndpoints() {}

    /** Retains the advertised host, including an IPv6 interface zone if present. */
    public static MemberEndpoint toEndpoint(Address address) {
        return new MemberEndpoint(address.getScopedHost(), address.getPort());
    }

    /**
     * Restores the wire address without resolving hostnames. A scoped IPv6 literal carries its zone
     * separately in the wire address. A missing member endpoint maps to a null wire address.
     */
    public static Address toAddress(MemberEndpoint member) {
        if (member == null) {
            return null;
        }
        String host = member.getHost();
        int scope = host.indexOf(':') >= 0 ? host.indexOf('%') : -1;
        if (scope < 0) {
            return Address.createUnresolvedAddress(host, member.getPort());
        }
        try {
            // A resolved numeric literal lets Hazelcast retain the IPv6 address family and scope.
            Address address = new Address(host.substring(0, scope), member.getPort());
            address.setScopeId(host.substring(scope + 1));
            return address;
        } catch (UnknownHostException invalidLiteral) {
            throw new IllegalArgumentException(
                    "Invalid scoped IPv6 worker address " + host, invalidLiteral);
        }
    }
}
