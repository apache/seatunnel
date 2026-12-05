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

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.MemberServices;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.operation.GetClusterHealthMetricsOperation;
import org.apache.seatunnel.engine.server.rest.service.CheckpointMonitorRestService;
import org.apache.seatunnel.engine.server.rest.service.EncryptConfigService;
import org.apache.seatunnel.engine.server.rest.service.JobInfoService;
import org.apache.seatunnel.engine.server.rest.service.LoggerLevelService;
import org.apache.seatunnel.engine.server.rest.service.MemberLogService;
import org.apache.seatunnel.engine.server.rest.service.OptionRulesService;
import org.apache.seatunnel.engine.server.rest.service.OverviewService;
import org.apache.seatunnel.engine.server.rest.service.RestServices;
import org.apache.seatunnel.engine.server.rest.service.RunningThreadService;
import org.apache.seatunnel.engine.server.rest.service.SystemMonitoringService;
import org.apache.seatunnel.engine.server.rest.service.ThreadDumpService;
import org.apache.seatunnel.engine.server.rest.service.UpdateTagsService;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Future;

/** Connects the legacy cluster services to the HTTP API during Hazelcast bootstrap. */
@Slf4j
public final class HazelcastRestServices {
    private HazelcastRestServices() {}

    public static SeaTunnelServer findServer(NodeEngineImpl nodeEngine, boolean shouldBeMaster) {
        SeaTunnelServer seaTunnelServer = null;
        try {
            com.hazelcast.instance.impl.NodeExtension nodeExtension =
                    nodeEngine.getNode().getNodeExtension();
            if (nodeExtension instanceof MemberServices) {
                EngineMember member = ((MemberServices) nodeExtension).getSeaTunnelServer();
                if (member instanceof SeaTunnelServer) {
                    seaTunnelServer = (SeaTunnelServer) member;
                }
            }
        } catch (Throwable ignored) {
            // ignore
        }

        if (seaTunnelServer == null) {
            Map<String, Object> extensionServices =
                    nodeEngine.getNode().getNodeExtension().createExtensionServices();
            seaTunnelServer =
                    (SeaTunnelServer) extensionServices.get(Constant.SEATUNNEL_SERVICE_NAME);
        }

        if (seaTunnelServer == null) {
            return null;
        }
        if (shouldBeMaster && !seaTunnelServer.isMasterNode()) {
            return null;
        }
        return seaTunnelServer;
    }

    public static SystemMonitoringService systemMonitoring(NodeEngineImpl nodeEngine) {
        return new SystemMonitoringService(
                () -> requestHealthMetrics(nodeEngine),
                () ->
                        findServer(nodeEngine, false)
                                .getSeaTunnelConfig()
                                .getEngineConfig()
                                .getHealthMetricsTimeoutSeconds());
    }

    private static Map<ExecutionAddress, Future<String>> requestHealthMetrics(
            NodeEngineImpl nodeEngine) {
        Map<ExecutionAddress, Future<String>> requests = new LinkedHashMap<>();
        for (Member member : nodeEngine.getHazelcastInstance().getCluster().getMembers()) {
            Address address = member.getAddress();
            ExecutionAddress endpoint = new ExecutionAddress(address.getHost(), address.getPort());
            try {
                requests.put(
                        endpoint,
                        NodeEngineUtil.sendOperationToMemberNode(
                                nodeEngine, new GetClusterHealthMetricsOperation(), address));
            } catch (Exception e) {
                log.error("Failed to send cluster health metrics request to {}", address, e);
                requests.put(endpoint, null);
            }
        }
        return requests;
    }

    public static RestServices create(NodeEngineImpl nodeEngine, SeaTunnelServer server) {
        MemberServices extension = (MemberServices) nodeEngine.getNode().getNodeExtension();
        HazelcastResourceQueries resources = new HazelcastResourceQueries(nodeEngine);
        HazelcastCheckpointReader remoteCheckpoints = new HazelcastCheckpointReader(nodeEngine);
        HazelcastHttpMemberDirectory httpMembers = new HazelcastHttpMemberDirectory(nodeEngine);
        return new RestServices(
                new CheckpointMonitorRestService(
                        () ->
                                server.usesLocalCheckpointOverview() && !server.isMasterNode()
                                        ? remoteCheckpoints
                                        : server.getCheckpointMonitorService()),
                new EncryptConfigService(),
                new JobInfoService(new HazelcastRestJobGateway(nodeEngine)),
                new MemberLogService(httpMembers),
                new LoggerLevelService(httpMembers),
                new OptionRulesService(),
                new OverviewService(resources::getOverviewInfo),
                resources,
                new RunningThreadService(),
                systemMonitoring(nodeEngine),
                new ThreadDumpService(),
                new UpdateTagsService(server.getClusterBackend()::updateLocalTags),
                resources,
                server::isMasterNode,
                server::getRealtimeMetricsService,
                extension::getMetricFamilySamples);
    }
}
