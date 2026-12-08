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

import java.util.List;

/**
 * The local membership view used to address other engine members. Discovery updates can arrive
 * between calls, so callers must handle a member leaving after a successful lookup.
 */
public interface ClusterMembership {
    /** Returns the endpoint advertised by this member at the time of the call. */
    MemberEndpoint localEndpoint();

    /**
     * Returns the elected coordinator in this member's current view, or null while no coordinator
     * is known.
     */
    MemberEndpoint coordinatorEndpoint();

    /**
     * Returns a detached snapshot of the visible members, including the local member. Membership
     * can change before a request reaches any endpoint in the snapshot.
     */
    List<MemberEndpoint> memberEndpoints();

    /**
     * Looks up an advertised member endpoint without initiating a network connection.
     *
     * @param host advertised host of the member, as recorded in its slot assignment
     * @param port advertised cluster port
     * @return true when the endpoint is present in this member's view
     */
    boolean containsMember(String host, int port);
}
