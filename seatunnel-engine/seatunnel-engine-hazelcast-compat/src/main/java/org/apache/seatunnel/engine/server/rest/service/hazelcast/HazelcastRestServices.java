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

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.MemberServices;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.operation.GetClusterHealthMetricsOperation;
import org.apache.seatunnel.engine.server.operation.GetJobTaskMappingOperation;
import org.apache.seatunnel.engine.server.rest.service.CheckpointMonitorRestService;
import org.apache.seatunnel.engine.server.rest.service.EncryptConfigService;
import org.apache.seatunnel.engine.server.rest.service.HttpMemberDirectory;
import org.apache.seatunnel.engine.server.rest.service.JobInfoService;
import org.apache.seatunnel.engine.server.rest.service.LoggerLevelService;
import org.apache.seatunnel.engine.server.rest.service.MemberLogService;
import org.apache.seatunnel.engine.server.rest.service.OptionRulesService;
import org.apache.seatunnel.engine.server.rest.service.OverviewService;
import org.apache.seatunnel.engine.server.rest.service.PendingJobsService;
import org.apache.seatunnel.engine.server.rest.service.RestJobGateway;
import org.apache.seatunnel.engine.server.rest.service.RestServices;
import org.apache.seatunnel.engine.server.rest.service.RunningThreadService;
import org.apache.seatunnel.engine.server.rest.service.SystemMonitoringService;
import org.apache.seatunnel.engine.server.rest.service.ThreadDumpService;
import org.apache.seatunnel.engine.server.rest.service.TraceTaskMappingService;
import org.apache.seatunnel.engine.server.rest.service.UpdateTagsService;
import org.apache.seatunnel.engine.server.rest.service.WorkerResourceService;
import org.apache.seatunnel.engine.server.rpc.MemberObservabilityGateway;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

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

    /**
     * Legacy HTTP processors are created before the engine member. Resolve its selected gateways on
     * the first request, after the membership and transport have been started.
     */
    public static Supplier<RestServices> memberServices(NodeEngineImpl nodeEngine) {
        return new Supplier<RestServices>() {
            private volatile RestServices current;

            @Override
            public RestServices get() {
                RestServices services = current;
                if (services == null) {
                    SeaTunnelServer server = findServer(nodeEngine, false);
                    if (server == null) {
                        throw new IllegalStateException("SeaTunnel member is unavailable");
                    }
                    services = server.getMemberBindings().restServices();
                    if (server.getRpcServices() != null) {
                        current = services;
                    }
                }
                return services;
            }
        };
    }

    /** Supplies this member's selected restore gateway to the 3.1 planning facade. */
    public static RestJobGateway jobGateway(NodeEngineImpl nodeEngine, SeaTunnelServer server) {
        RestJobGateway legacy = new HazelcastRestJobGateway(nodeEngine);
        if (server.getRpcServices() == null) {
            requireCarrier(server, null);
            return legacy;
        }
        return server.getRpcServices()
                .observability()
                .jobGateway(legacy, () -> usesMemberFrames(server));
    }

    private static boolean usesMemberFrames(SeaTunnelServer server) {
        if (server.getRpcServices() == null) {
            requireCarrier(server, null);
            return false;
        }
        MemberEndpoint peer = server.getClusterBackend().coordinatorEndpoint();
        return requireCarrier(server, server.getRpcServices().observability())
                || (peer != null && server.getMemberBindings().supportsMemberFrames(peer));
    }

    /** A member with a separate carrier keeps using it throughout elections and startup. */
    private static boolean requireCarrier(
            SeaTunnelServer server, MemberObservabilityGateway gateway) {
        boolean separateCarrier =
                !server.getSeaTunnelConfig().getEngineConfig().usesNativeMemberServices();
        if (separateCarrier && gateway == null) {
            throw new IllegalStateException("Configured member RPC services are unavailable");
        }
        return separateCarrier;
    }

    /** Serves the released ASCII trace endpoint through the elected coordinator's gateway. */
    public static TraceTaskMappingService traceTaskMapping(NodeEngineImpl nodeEngine) {
        return new TraceTaskMappingService(
                () -> findServer(nodeEngine, true),
                jobId -> {
                    SeaTunnelServer server = findServer(nodeEngine, false);
                    if (usesMemberFrames(server)) {
                        return server.getRpcServices().observability().taskMapping(jobId);
                    }
                    return NodeEngineUtil.<String>sendOperationToMasterNode(
                                    nodeEngine, new GetJobTaskMappingOperation(jobId))
                            .join();
                });
    }

    public static SystemMonitoringService systemMonitoring(NodeEngineImpl nodeEngine) {
        return memberServices(nodeEngine).get().getSystemMonitoring();
    }

    private static Map<ExecutionAddress, Future<String>> requestHealthMetrics(
            NodeEngineImpl nodeEngine,
            SeaTunnelServer server,
            MemberObservabilityGateway gateway,
            Predicate<MemberEndpoint> supportsFrames) {
        Map<ExecutionAddress, Future<String>> requests = new LinkedHashMap<>();
        for (MemberEndpoint peer : server.getClusterBackend().memberEndpoints()) {
            ExecutionAddress endpoint = new ExecutionAddress(peer.getHost(), peer.getPort());
            try {
                if (gateway != null && supportsFrames.test(peer)) {
                    requests.put(endpoint, gateway.health(peer));
                    continue;
                }
                requests.put(
                        endpoint,
                        NodeEngineUtil.sendOperationToMemberNode(
                                nodeEngine,
                                new GetClusterHealthMetricsOperation(),
                                Address.createUnresolvedAddress(peer.getHost(), peer.getPort())));
            } catch (Exception e) {
                log.error("Failed to send cluster health metrics request to {}", endpoint, e);
                requests.put(endpoint, null);
            }
        }
        return requests;
    }

    public static RestServices create(NodeEngineImpl nodeEngine, SeaTunnelServer server) {
        return create(nodeEngine, server, null, ignored -> false);
    }

    public static RestServices create(
            NodeEngineImpl nodeEngine, SeaTunnelServer server, MemberObservabilityGateway gateway) {
        return create(nodeEngine, server, gateway, ignored -> true);
    }

    /**
     * Resolves the recipient's protocol capability on each call, including after a master change.
     */
    public static RestServices create(
            NodeEngineImpl nodeEngine,
            SeaTunnelServer server,
            MemberObservabilityGateway gateway,
            Predicate<MemberEndpoint> supportsFrames) {
        boolean separateCarrier = requireCarrier(server, gateway);
        Predicate<MemberEndpoint> useFrames =
                peer ->
                        separateCarrier
                                || (gateway != null && peer != null && supportsFrames.test(peer));
        BooleanSupplier modern =
                () -> useFrames.test(server.getClusterBackend().coordinatorEndpoint());
        MemberServices extension = (MemberServices) nodeEngine.getNode().getNodeExtension();
        HazelcastResourceQueries resources = new HazelcastResourceQueries(nodeEngine);
        HazelcastHttpMemberDirectory localDirectory = new HazelcastHttpMemberDirectory(nodeEngine);
        HttpMemberDirectory httpMembers =
                gateway == null
                        ? localDirectory
                        : new HttpMemberDirectory() {
                            @Override
                            public HttpConfig localConfig() {
                                return localDirectory.localConfig();
                            }

                            @Override
                            public ExecutionAddress localHttpAddress() {
                                return localDirectory.localHttpAddress();
                            }

                            @Override
                            public Iterable<ExecutionAddress> members() {
                                return server.getClusterBackend().memberEndpoints().stream()
                                        .map(
                                                peer ->
                                                        new ExecutionAddress(
                                                                peer.getHost(), peer.getPort()))
                                        .collect(Collectors.toList());
                            }

                            @Override
                            public int httpPort(ExecutionAddress address)
                                    throws InterruptedException, ExecutionException {
                                MemberEndpoint endpoint =
                                        new MemberEndpoint(
                                                address.getHostname(), address.getPort());
                                return useFrames.test(endpoint)
                                        ? gateway.httpPort(endpoint)
                                        : localDirectory.httpPort(address);
                            }
                        };
        HazelcastRestJobGateway legacyJobs = new HazelcastRestJobGateway(nodeEngine);
        JobInfoService jobs =
                gateway == null
                        ? new JobInfoService(legacyJobs)
                        : gateway.jobInfo(legacyJobs, modern);
        PendingJobsService pending =
                (tags, id, limit) ->
                        modern.getAsBoolean()
                                ? gateway.getPendingJobs(tags, id, limit)
                                : resources.getPendingJobs(tags, id, limit);
        WorkerResourceService workers =
                () ->
                        modern.getAsBoolean()
                                ? gateway.getWorkerResources()
                                : resources.getWorkerResources();
        SystemMonitoringService monitoring =
                new SystemMonitoringService(
                        () -> requestHealthMetrics(nodeEngine, server, gateway, useFrames),
                        () ->
                                server.getSeaTunnelConfig()
                                        .getEngineConfig()
                                        .getHealthMetricsTimeoutSeconds());
        return new RestServices(
                new CheckpointMonitorRestService(server::getCheckpointMonitorService),
                new EncryptConfigService(),
                jobs,
                new MemberLogService(httpMembers),
                new LoggerLevelService(httpMembers),
                new OptionRulesService(),
                new OverviewService(
                        tags ->
                                modern.getAsBoolean()
                                        ? gateway.getOverviewInfo(tags)
                                        : resources.getOverviewInfo(tags)),
                pending,
                new RunningThreadService(),
                monitoring,
                new ThreadDumpService(),
                new UpdateTagsService(server.getClusterBackend()::updateLocalTags),
                workers,
                server::isMasterNode,
                server::getRealtimeMetricsService,
                extension::getMetricFamilySamples);
    }
}
