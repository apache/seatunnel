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

package org.apache.seatunnel.engine.server.telemetry.metrics.hazelcast;

import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.server.JobDispatcher;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.telemetry.metrics.EngineMetricContext;

import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.instance.impl.Node;

/** Bridges engine Prometheus scrapes to the member currently hosting the engine. */
public final class HazelcastEngineMetricContext implements EngineMetricContext {
    private final Node node;

    public HazelcastEngineMetricContext(Node node) {
        this.node = node;
    }

    @Override
    public SeaTunnelServer server() {
        return node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    @Override
    public JobDispatcher coordinator() {
        try {
            return server().getCoordinatorService();
        } catch (SeaTunnelEngineException unavailable) {
            throw new EngineOperationException(unavailable.getMessage(), unavailable);
        }
    }

    @Override
    public boolean isMaster() {
        SeaTunnelServer member = server();
        return member != null && member.getClusterBackend() != null && member.isMasterNode();
    }

    @Override
    public String clusterName() {
        return node.getConfig().getClusterName();
    }

    @Override
    public String localAddress() {
        MemberImpl member = node.nodeEngine.getLocalMember();
        return member.getInetAddress().getHostAddress() + ":" + member.getPort();
    }
}
