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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastClusterBackend;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.exception.JobDefineCheckException;
import org.apache.seatunnel.engine.compat.hazelcast.HazelcastDeploymentPayloadCodec;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.JobRegistration;
import org.apache.seatunnel.engine.core.parse.InvalidJobDefinitionException;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointTaskGateway;
import org.apache.seatunnel.engine.server.checkpoint.hazelcast.HazelcastCheckpointTaskGateway;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.hazelcast.HazelcastEngineStateStores;
import org.apache.seatunnel.engine.server.event.HazelcastJobEventReporter;
import org.apache.seatunnel.engine.server.event.JobEventReporter;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobController;
import org.apache.seatunnel.engine.server.master.JobHistory;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.metrics.HazelcastWorkerMetricQueries;
import org.apache.seatunnel.engine.server.metrics.WorkerMetricQueries;
import org.apache.seatunnel.engine.server.observability.RealtimeMetricsService;
import org.apache.seatunnel.engine.server.resourcemanager.HazelcastResourceManagerGateway;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerGateway;
import org.apache.seatunnel.engine.server.rest.service.RestServices;
import org.apache.seatunnel.engine.server.rest.service.hazelcast.HazelcastRestServices;
import org.apache.seatunnel.engine.server.rpc.MemberRpcGateways;
import org.apache.seatunnel.engine.server.rpc.MemberRpcServices;
import org.apache.seatunnel.engine.server.rpc.WorkerExecutionGateway;
import org.apache.seatunnel.engine.server.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.rpc.hazelcast.HazelcastMemberRpcTransport;
import org.apache.seatunnel.engine.server.rpc.hazelcast.HazelcastWorkerExecutionGateway;
import org.apache.seatunnel.engine.server.rpc.hazelcast.HazelcastWorkerTaskGateway;
import org.apache.seatunnel.engine.server.service.jar.ConnectorArtifactGateway;
import org.apache.seatunnel.engine.server.service.jar.ConnectorPackageService;
import org.apache.seatunnel.engine.server.service.jar.HazelcastConnectorArtifactGateway;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import org.apache.seatunnel.engine.store.event.EventBufferFactory;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastEventBufferFactory;

import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.function.Function;

/** Adapters for the local Hazelcast member behind the 3.1.0 deployment contract. */
public final class HazelcastMemberBindings implements MemberBindings, MemberRpcGateways {
    private final NodeEngineImpl nodeEngine;
    private HazelcastMemberRpcTransport nativeTransport;
    private final WorkerMetricQueries workerMetrics;
    private final ResourceManagerGateway resourceManagerGateway;
    private final DeploymentPayloadCodec payloadCodec;
    private final SeaTunnelServer server;

    private HazelcastMemberBindings(SeaTunnelServer server) {
        this.server = server;
        this.nodeEngine = server.getNodeEngine();
        this.workerMetrics = new HazelcastWorkerMetricQueries(nodeEngine);
        this.resourceManagerGateway = new HazelcastResourceManagerGateway(nodeEngine);
        this.payloadCodec =
                new HazelcastDeploymentPayloadCodec(nodeEngine.getSerializationService());
    }

    @Override
    public HazelcastMemberRpcTransport nativeRpcTransport() {
        nativeTransport =
                new HazelcastMemberRpcTransport(
                        nodeEngine,
                        server.getSeaTunnelConfig().getEngineConfig().getRpcRequestTimeoutMillis());
        return nativeTransport;
    }

    @Override
    public MemberRpcGateways nativeGateways(MemberRpcServices framed) {
        return new HazelcastMemberGateways(
                nodeEngine, this, framed, nativeTransport::supportsMemberFrames);
    }

    @Override
    public ConnectorPackageService connectorPackages(EngineMember member) {
        return new ConnectorPackageService(server);
    }

    @Override
    public JobRegistration registerDeployment(long timestamp, byte[] deployment) {
        return JobInfo.fromDeployment(timestamp, deployment);
    }

    @Override
    public JobController createJobController(
            long jobId,
            byte[] deployment,
            ExecutorService executor,
            org.apache.seatunnel.engine.server.resourcemanager.WorkerResourceManager resources,
            JobHistory history,
            EngineStateStores stores,
            EngineConfig config,
            EngineMember member) {
        return new JobMaster(
                jobId, deployment, executor, resources, history, stores, config, member);
    }

    @Override
    public org.apache.seatunnel.engine.server.dag.physical.TaskGroupVertex.Factory planVertices() {
        return org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex.factory(nodeEngine);
    }

    @Override
    public EventBufferFactory eventBuffers() {
        return new HazelcastEventBufferFactory(nodeEngine.getHazelcastInstance());
    }

    @Override
    public Future<Void> clearTaskGroup(MemberEndpoint worker, TaskGroupLocation taskGroup) {
        return NodeEngineUtil.sendOperationToMemberNode(
                        nodeEngine,
                        new CleanTaskGroupContextOperation(taskGroup),
                        HazelcastMemberEndpoints.toAddress(worker))
                .thenApply(ignored -> null);
    }

    @Override
    public JobHistory.Factory jobHistoryFactory() {
        return (running, pending, active, states, metrics, plans, retention) ->
                new JobHistoryService(
                        nodeEngine,
                        running,
                        nodeEngine.getLogger(CoordinatorService.class),
                        pending,
                        active,
                        states,
                        metrics,
                        plans,
                        retention,
                        this::removeWorkerLogs);
    }

    @Override
    public RuntimeException jobDefinitionFailure(InvalidJobDefinitionException failure) {
        return new JobDefineCheckException(failure.getMessage(), failure.getCause());
    }

    @Override
    public DeploymentPayloadCodec payloadCodec() {
        return payloadCodec;
    }

    @Override
    public ZetaClusterBackend clusterBackend() {
        return new HazelcastClusterBackend(nodeEngine, Constant.SEATUNNEL_ID_GENERATOR_NAME);
    }

    @Override
    public ClassLoaderService classLoaderService(boolean cacheMode) {
        return new DefaultClassLoaderService(cacheMode, nodeEngine);
    }

    @Override
    public SlotService slotService(WorkerTaskExecutor worker, SlotServiceConfig config) {
        return new DefaultSlotService(
                nodeEngine, worker, config, server.getMemberGateways().resourceManagerGateway());
    }

    @Override
    public WorkerExecutionGateway workerExecutionGateway() {
        return new HazelcastWorkerExecutionGateway(nodeEngine);
    }

    @Override
    public TaskExecutionService taskExecutionService(EngineMember member) {
        return new TaskExecutionService(
                member.getClassLoaderService(),
                nodeEngine,
                member.getEngineContext(),
                member.getEventService(),
                server.getSeaTunnelConfig(),
                server.getMemberGateways());
    }

    @Override
    public CoordinatorService coordinatorService(EngineMember member) {
        return new CoordinatorService(
                nodeEngine,
                server,
                member.getEngineContext(),
                member.getSeaTunnelConfig().getEngineConfig(),
                org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory
                        .forDeployment(member.getResourceManagerDeployment()));
    }

    @Override
    public RealtimeMetricsService realtimeMetricsService(JobDispatcher coordinator) {
        return new RealtimeMetricsService(server, coordinator);
    }

    /** Binds the already-running node supplied by the member launcher. */
    public static final class Factory implements MemberBindings.Factory {
        @Override
        public String identifier() {
            return HazelcastClusterBackend.IDENTIFIER;
        }

        @Override
        public HazelcastMemberBindings bind(EngineMember member) {
            if (!(member instanceof SeaTunnelServer)) {
                throw new IllegalArgumentException(
                        "Hazelcast bindings require a Hazelcast-managed member");
            }
            return new HazelcastMemberBindings((SeaTunnelServer) member);
        }
    }

    @Override
    public WorkerMetricQueries workerMetrics() {
        return workerMetrics;
    }

    @Override
    public String localHealthMetrics() {
        return server.getSeaTunnelHealthMonitor().getHealthMetrics().render();
    }

    @Override
    public RestServices restServices() {
        MemberRpcServices services = server.getRpcServices();
        return services == null
                ? HazelcastRestServices.create(nodeEngine, server)
                : HazelcastRestServices.create(
                        nodeEngine, server, services.observability(), this::supportsMemberFrames);
    }

    @Override
    public Map<String, String> localMetricTags() {
        return Map.of(
                MetricTags.MEMBER, nodeEngine.getLocalMember().getUuid().toString(),
                MetricTags.ADDRESS, nodeEngine.getThisAddress().toString());
    }

    @Override
    public boolean supportsMemberFrames(MemberEndpoint peer) {
        if (nativeTransport == null) {
            throw new IllegalStateException("Native member RPC services are unavailable");
        }
        return nativeTransport.supportsMemberFrames(peer);
    }

    private void removeWorkerLogs(long jobId, ExecutionAddress worker) {
        MemberRpcServices services = server.getRpcServices();
        if (services != null
                && supportsMemberFrames(
                        new MemberEndpoint(worker.getHostname(), worker.getPort()))) {
            services.observability().removeWorkerLogs(jobId, worker);
        } else {
            JobHistoryService.removeWorkerLogs(nodeEngine, jobId, worker);
        }
    }

    @Override
    public JobEventReporter eventReporter() {
        return new HazelcastJobEventReporter(nodeEngine);
    }

    @Override
    public ConnectorArtifactGateway connectorArtifacts() {
        return new HazelcastConnectorArtifactGateway(nodeEngine);
    }

    @Override
    public ResourceManager createResourceManager(
            EngineConfig config, ResourceManagerDeployment deployment) {
        return ResourceManagerFactory.forDeployment(deployment)
                .createResourceManager(nodeEngine, config);
    }

    @Override
    public ResourceManagerGateway resourceManagerGateway() {
        return resourceManagerGateway;
    }

    @Override
    public WorkerTaskGateway workerTaskGateway() {
        return new HazelcastWorkerTaskGateway(nodeEngine);
    }

    @Override
    public CheckpointTaskGateway checkpointTasks(
            Function<TaskGroupLocation, MemberEndpoint> taskOwners) {
        return new HazelcastCheckpointTaskGateway(nodeEngine, taskOwners);
    }

    @Override
    public EngineStateStores stateStores(int metricsPartitionCount) {
        return new HazelcastEngineStateStores(nodeEngine, metricsPartitionCount);
    }
}
