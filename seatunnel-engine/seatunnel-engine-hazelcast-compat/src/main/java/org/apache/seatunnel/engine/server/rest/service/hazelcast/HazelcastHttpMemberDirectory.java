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

package org.apache.seatunnel.engine.server.rest.service.hazelcast;

import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.operation.GetNodeHttpPortOperation;
import org.apache.seatunnel.engine.server.rest.service.HttpMemberDirectory;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/** Resolves each member's actual Jetty port using the existing SeaTunnel member operation. */
public final class HazelcastHttpMemberDirectory implements HttpMemberDirectory {
    private final NodeEngineImpl nodeEngine;

    public HazelcastHttpMemberDirectory(NodeEngineImpl nodeEngine) {
        this.nodeEngine = nodeEngine;
    }

    @Override
    public HttpConfig localConfig() {
        return server().getSeaTunnelConfig().getEngineConfig().getHttpConfig();
    }

    @Override
    public ExecutionAddress localHttpAddress() {
        return new ExecutionAddress(nodeEngine.getThisAddress().getHost(), server().getHttpPort());
    }

    @Override
    public Iterable<ExecutionAddress> members() {
        return nodeEngine.getClusterService().getMembers().stream()
                .map(
                        member ->
                                new ExecutionAddress(
                                        member.getAddress().getHost(),
                                        member.getAddress().getPort()))
                .collect(Collectors.toList());
    }

    @Override
    public int httpPort(ExecutionAddress member) throws InterruptedException, ExecutionException {
        Address address = Address.createUnresolvedAddress(member.getHostname(), member.getPort());
        return NodeEngineUtil.<Integer>sendOperationToMemberNode(
                        nodeEngine, new GetNodeHttpPortOperation(), address)
                .get();
    }

    private SeaTunnelServer server() {
        SeaTunnelServer server = HazelcastRestServices.findServer(nodeEngine, false);
        if (server == null) {
            throw new IllegalStateException("SeaTunnel server is not available on this node.");
        }
        return server;
    }
}
