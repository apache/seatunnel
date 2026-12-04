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

package org.apache.seatunnel.engine.cluster;

import java.util.Objects;

/**
 * Advertised host and port of a cluster member. Matching uses the advertised host string verbatim
 * without DNS resolution. A restarted process may reuse an endpoint, so it does not identify a
 * particular member incarnation.
 */
public final class MemberEndpoint {
    private final String host;
    private final int port;

    /**
     * @param host advertised hostname or IP address
     * @param port advertised cluster port
     */
    public MemberEndpoint(String host, int port) {
        this.host = Objects.requireNonNull(host, "host");
        this.port = port;
    }

    /** @return the original host without DNS resolution */
    public String getHost() {
        return host;
    }

    /** @return the port advertised by the member */
    public int getPort() {
        return port;
    }

    /** Returns the address key used where an IPv6 routing zone is not part of identity. */
    public MemberEndpoint withoutIpv6Scope() {
        int zone = host.indexOf(':') < 0 ? -1 : host.indexOf('%');
        return zone < 0 ? this : new MemberEndpoint(host.substring(0, zone), port);
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof MemberEndpoint)) {
            return false;
        }
        MemberEndpoint endpoint = (MemberEndpoint) other;
        return port == endpoint.port && host.equals(endpoint.host);
    }

    @Override
    public int hashCode() {
        return 31 * port + host.hashCode();
    }

    /** Returns a host:port endpoint, with brackets around IPv6 literals. */
    @Override
    public String toString() {
        return (host.contains(":") && !host.startsWith("[") ? "[" + host + "]" : host) + ":" + port;
    }
}
