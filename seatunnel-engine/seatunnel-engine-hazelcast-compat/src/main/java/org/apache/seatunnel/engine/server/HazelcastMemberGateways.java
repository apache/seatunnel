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

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointTaskGateway;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.TaskGroupVertex;
import org.apache.seatunnel.engine.server.event.JobEventReporter;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.metrics.WorkerMetricQueries;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerGateway;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;
import org.apache.seatunnel.engine.server.rpc.MemberRpcGateways;
import org.apache.seatunnel.engine.server.rpc.MemberRpcServices;
import org.apache.seatunnel.engine.server.rpc.WorkerExecutionGateway;
import org.apache.seatunnel.engine.server.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.rpc.hazelcast.NegotiatedWorkerGateways;
import org.apache.seatunnel.engine.server.service.jar.ConnectorArtifactGateway;
import org.apache.seatunnel.engine.server.service.slot.SlotAllocationResult;

import com.hazelcast.spi.impl.NodeEngine;

import java.util.List;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Selects the representation supported by the observed destination before sending a command. An
 * upgraded peer receives the SeaTunnel member frame. A member advertising only the 3.1 operations
 * receives that representation, including its original deployment payload.
 */
final class HazelcastMemberGateways
        implements MemberRpcGateways, ResourceManagerGateway, ConnectorArtifactGateway {
    private final NodeEngine node;
    private final MemberRpcGateways legacy;
    private final MemberRpcServices framed;
    private final Predicate<MemberEndpoint> supportsFrames;

    HazelcastMemberGateways(
            NodeEngine node,
            MemberRpcGateways legacy,
            MemberRpcServices framed,
            Predicate<MemberEndpoint> supportsFrames) {
        this.node = node;
        this.legacy = legacy;
        this.framed = framed;
        this.supportsFrames = supportsFrames;
    }

    @Override
    public DeploymentPayloadCodec payloadCodec() {
        return framed.payloadCodec();
    }

    @Override
    public WorkerExecutionGateway workerExecutionGateway() {
        return NegotiatedWorkerGateways.workerExecution(
                framed.commands(),
                legacy.workerExecutionGateway(),
                this::coordinatorEndpoint,
                supportsFrames);
    }

    @Override
    public WorkerTaskGateway workerTaskGateway() {
        return NegotiatedWorkerGateways.workerTasks(
                framed.commands(),
                legacy.workerTaskGateway(),
                this::coordinatorEndpoint,
                supportsFrames);
    }

    @Override
    public CheckpointTaskGateway checkpointTasks(
            Function<TaskGroupLocation, MemberEndpoint> owners) {
        return NegotiatedWorkerGateways.checkpointTasks(
                framed.commands(), legacy.checkpointTasks(owners), owners, supportsFrames);
    }

    @Override
    public TaskGroupVertex.Factory planVertices() {
        return PhysicalVertex.negotiatedFactory(node, framed.scheduling(), supportsFrames);
    }

    @Override
    public Future<Void> clearTaskGroup(MemberEndpoint worker, TaskGroupLocation group) {
        return supportsFrames.test(worker)
                ? framed.clearTaskGroup(worker, group)
                : legacy.clearTaskGroup(worker, group);
    }

    @Override
    public WorkerMetricQueries workerMetrics() {
        return framed.observability().workerMetrics(supportsFrames, legacy.workerMetrics());
    }

    @Override
    public JobEventReporter eventReporter() {
        return framed.observability().eventReporter(supportsFrames, legacy.eventReporter());
    }

    @Override
    public ResourceManagerGateway resourceManagerGateway() {
        return this;
    }

    @Override
    public ConnectorArtifactGateway connectorArtifacts() {
        return this;
    }

    @Override
    public MemberEndpoint coordinatorEndpoint() {
        return framed.scheduling().coordinatorEndpoint();
    }

    @Override
    public MemberEndpoint localEndpoint() {
        return framed.scheduling().localEndpoint();
    }

    @Override
    public List<MemberEndpoint> memberEndpoints() {
        return framed.scheduling().memberEndpoints();
    }

    @Override
    public boolean containsMember(String host, int port) {
        return framed.scheduling().containsMember(host, port);
    }

    private ResourceManagerGateway resources(MemberEndpoint peer) {
        return supportsFrames.test(peer) ? framed.scheduling() : legacy.resourceManagerGateway();
    }

    @Override
    public CompletableFuture<Void> heartbeat(WorkerResources profile) {
        return resources(coordinatorEndpoint()).heartbeat(profile);
    }

    @Override
    public CompletableFuture<WorkerResources> syncWorker(MemberEndpoint worker) {
        return resources(worker).syncWorker(worker);
    }

    @Override
    public CompletableFuture<Void> resetWorker(WorkerResources profile) {
        return resources(profile.endpoint()).resetWorker(profile);
    }

    @Override
    public CompletableFuture<SlotAllocationResult> requestSlot(
            long job, ResourceProfile resource, WorkerResources worker) {
        return resources(worker.endpoint()).requestSlot(job, resource, worker);
    }

    @Override
    public CompletableFuture<WorkerResources> releaseSlot(long job, SlotAllocation slot) {
        return resources(slot.workerEndpoint()).releaseSlot(job, slot);
    }

    private ConnectorArtifactGateway connectorArtifacts(MemberEndpoint worker) {
        return supportsFrames.test(worker) ? framed.scheduling() : legacy.connectorArtifacts();
    }

    @Override
    public void install(MemberEndpoint worker, ConnectorJar jar, ConnectorJarIdentifier id) {
        connectorArtifacts(worker).install(worker, jar, id);
    }

    @Override
    public void requestDeletion(MemberEndpoint worker, ConnectorJarIdentifier id) {
        connectorArtifacts(worker).requestDeletion(worker, id);
    }
}
