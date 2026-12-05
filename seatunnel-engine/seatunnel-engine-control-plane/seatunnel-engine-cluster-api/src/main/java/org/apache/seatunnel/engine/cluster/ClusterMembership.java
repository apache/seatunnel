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

/** The membership view held by one running engine member. */
public interface ClusterMembership {
    /** @return this member's advertised endpoint at the time of the call */
    MemberEndpoint localEndpoint();

    /**
     * @return the elected coordinator endpoint in the current view, or null if the view has no
     *     coordinator
     */
    MemberEndpoint coordinatorEndpoint();

    /**
     * @return detached snapshot of the endpoints currently visible to this member, including
     *     itself; a member can join or leave before a later request reaches the endpoint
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
