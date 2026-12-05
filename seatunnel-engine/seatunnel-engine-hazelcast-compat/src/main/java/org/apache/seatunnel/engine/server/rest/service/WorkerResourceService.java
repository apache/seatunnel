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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.diagnostic.WorkerResourceSnapshot;
import org.apache.seatunnel.engine.server.rest.service.hazelcast.HazelcastResourceQueries;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.NodeEngineImpl;

/** Preserves the 3.1 worker-inventory constructor and its overridable member lookup. */
public class WorkerResourceService extends BaseService {
    public WorkerResourceService(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    public WorkerResourceSnapshot getWorkerResources() {
        return HazelcastResourceQueries.workerResources(
                getSeaTunnelServer(true), nodeEngine, this::invokeOnMaster);
    }

    protected WorkerResourceSnapshot invokeOnMaster(Address masterAddress) {
        SeaTunnelServer member = getSeaTunnelServer(false);
        if (member == null || member.getRpcServices() == null) {
            throw new IllegalStateException("Member RPC services are unavailable");
        }
        MemberEndpoint target = HazelcastMemberEndpoints.toEndpoint(masterAddress);
        if (!member.getSeaTunnelConfig().getEngineConfig().usesNativeMemberServices()
                || member.getMemberBindings().supportsMemberFrames(target)) {
            return member.getRpcServices().observability().workerResources(target);
        }
        return HazelcastResourceQueries.invokeReleased(nodeEngine, masterAddress);
    }
}
