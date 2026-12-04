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

import java.util.Map;

import org.apache.seatunnel.engine.server.NodeExtension;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.rest.service.RestServices;
import org.apache.seatunnel.engine.server.rest.service.CheckpointMonitorRestService;
import org.apache.seatunnel.engine.server.rest.service.EncryptConfigService;
import org.apache.seatunnel.engine.server.rest.service.JobInfoService;
import org.apache.seatunnel.engine.server.rest.service.LogService;
import org.apache.seatunnel.engine.server.rest.service.LoggerLevelService;
import org.apache.seatunnel.engine.server.rest.service.OptionRulesService;
import org.apache.seatunnel.engine.server.rest.service.OverviewService;
import org.apache.seatunnel.engine.server.rest.service.RunningThreadService;
import org.apache.seatunnel.engine.server.rest.service.SystemMonitoringService;
import org.apache.seatunnel.engine.server.rest.service.ThreadDumpService;
import org.apache.seatunnel.engine.server.rest.service.UpdateTagsService;

import com.hazelcast.spi.impl.NodeEngineImpl;

/** Connects the legacy cluster services to the HTTP API during Hazelcast bootstrap. */
public final class HazelcastRestServices {
    private HazelcastRestServices() {}

    public static SeaTunnelServer findServer(NodeEngineImpl nodeEngine, boolean shouldBeMaster) {
        SeaTunnelServer seaTunnelServer = null;
        try {
            com.hazelcast.instance.impl.NodeExtension nodeExtension =
                    nodeEngine.getNode().getNodeExtension();
            if (nodeExtension instanceof org.apache.seatunnel.engine.server.NodeExtension) {
                seaTunnelServer =
                        ((org.apache.seatunnel.engine.server.NodeExtension) nodeExtension)
                                .getSeaTunnelServer();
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

    public static RestServices create(NodeEngineImpl nodeEngine, SeaTunnelServer server) {
        NodeExtension extension = (NodeExtension) nodeEngine.getNode().getNodeExtension();
        HazelcastResourceQueries resources = new HazelcastResourceQueries(nodeEngine);
        return new RestServices(
                new CheckpointMonitorRestService(nodeEngine),
                new EncryptConfigService(),
                new JobInfoService(nodeEngine),
                new LogService(nodeEngine),
                new LoggerLevelService(nodeEngine),
                new OptionRulesService(),
                new OverviewService(resources::getOverviewInfo),
                resources,
                new RunningThreadService(),
                new SystemMonitoringService(nodeEngine),
                new ThreadDumpService(),
                new UpdateTagsService(server.getClusterBackend()::updateLocalTags),
                resources,
                server::isMasterNode,
                server::getRealtimeMetricsService,
                extension::getMetricFamilySamples);
    }
}
