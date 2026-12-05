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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.protocol.MemberClientProtocol;
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;
import org.apache.seatunnel.engine.rpc.CheckpointTaskGateway;
import org.apache.seatunnel.engine.rpc.ConnectorArtifactGateway;
import org.apache.seatunnel.engine.rpc.MemberRpcCaller;
import org.apache.seatunnel.engine.rpc.MemberRpcReplies;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.rpc.ResourceManagerGateway;
import org.apache.seatunnel.engine.rpc.WorkerExecutionGateway;
import org.apache.seatunnel.engine.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.dag.physical.TaskGroupVertex;
import org.apache.seatunnel.engine.server.event.JobEventReporter;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.metrics.WorkerMetricQueries;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Future;
import java.util.function.Function;

/** Owns one member's authenticated carrier and engine command handlers. */
public final class MemberRpcServices implements MemberRpcGateways, AutoCloseable {
    private final EngineMember member;
    private final MemberRpcTransport transport;
    private final MemberCommandGateway commands;
    private final MemberClientGateway clients;
    private final MemberSchedulingGateway scheduling;
    private final MemberObservabilityGateway observability;

    MemberRpcServices(
            EngineMember member,
            MemberRpcTransport transport,
            Function<MemberEndpoint, MemberEndpoint> endpoints) {
        this.member = member;
        this.transport = MemberRpcReplies.client(transport);
        commands = new MemberCommandGateway(member, this.transport, endpoints);
        clients = new MemberClientGateway(this.transport, endpoints);
        scheduling = new MemberSchedulingGateway(member, this.transport, endpoints);
        observability = new MemberObservabilityGateway(member, this.transport, endpoints);
    }

    /**
     * Opens the single transport required for the selected cluster backend. The member's in-band
     * carrier reuses its existing listener; a separate listener advertises the bound port before
     * the member joins the cluster.
     */
    public static MemberRpcServices open(EngineMember member, EngineConfig config) {
        boolean inBand = config.usesNativeMemberServices();
        ZetaClusterBackend cluster = member.getClusterBackend();
        MemberRpcTransport transport =
                inBand
                        ? member.getMemberBindings().nativeRpcTransport()
                        : bindListener(cluster.localEndpoint(), config, member::handleMemberRpc);
        try {
            if (!inBand) {
                cluster.advertiseRpcListener(
                        transport.localPort(), transport.localCertificateFingerprint());
            }
            return new MemberRpcServices(
                    member, transport, inBand ? Function.identity() : cluster::rpcEndpoint);
        } catch (RuntimeException | Error failure) {
            transport.close();
            throw failure;
        }
    }

    private static MemberRpcTransport bindListener(
            MemberEndpoint local, EngineConfig config, MemberRpcTransport.Handler handler) {
        String selected = config.getRpcTransport();
        MemberRpcTransport.Provider provider = MemberRpcTransport.load(selected);
        MemberEndpoint bind = new MemberEndpoint(local.getHost(), config.getRpcPort());
        MemberRpcTransport.Credentials credentials =
                new MemberRpcTransport.Credentials(
                        configuredPath(config.getRpcCertificateChain()),
                        configuredPath(config.getRpcPrivateKey()),
                        configuredPath(config.getRpcTrustBundle()));
        try {
            return provider.bind(
                    bind,
                    Duration.ofMillis(config.getRpcRequestTimeoutMillis()),
                    credentials,
                    config.getRpcOptions(),
                    handler);
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Cannot start " + selected + " member RPC at " + bind, failure);
        }
    }

    private static Path configuredPath(String value) {
        return value == null || value.isBlank() ? null : Path.of(value);
    }

    /**
     * Applies an authenticated request using the engine protocol identified by its frame header.
     */
    public CompletionStage<byte[]> handle(byte[] frame) {
        return MemberRpcReplies.receive(this::dispatch, frame);
    }

    private CompletionStage<byte[]> dispatch(byte[] frame) throws Exception {
        MemberRpcCaller.requireMember(member.getClusterBackend());
        if (MemberRpcFrame.matches(frame, MemberClientProtocol.MAGIC)) {
            return MemberClientGateway.handle(member, frame);
        }
        if (MemberCommandGateway.handles(frame)) {
            return commands.handle(frame);
        }
        if (MemberSchedulingGateway.handles(frame)) {
            return MemberSchedulingGateway.handle(member, frame);
        }
        if (MemberObservabilityGateway.handles(frame)) {
            return MemberObservabilityGateway.handle(member, frame);
        }
        throw new IllegalArgumentException("Unrecognized member RPC protocol");
    }

    /** Returns the job command transport used by a member admitting external SDK requests. */
    public MemberClientGateway clients() {
        return clients;
    }

    public MemberCommandGateway commands() {
        return commands;
    }

    public MemberSchedulingGateway scheduling() {
        return scheduling;
    }

    public MemberObservabilityGateway observability() {
        return observability;
    }

    @Override
    public WorkerTaskGateway workerTaskGateway() {
        return commands.workerTasks();
    }

    @Override
    public WorkerExecutionGateway workerExecutionGateway() {
        return commands.workerExecution();
    }

    @Override
    public CheckpointTaskGateway checkpointTasks(
            Function<TaskGroupLocation, MemberEndpoint> owners) {
        return commands.checkpointTasks(owners);
    }

    @Override
    public DeploymentPayloadCodec payloadCodec() {
        return scheduling.payloadCodec();
    }

    @Override
    public TaskGroupVertex.Factory planVertices() {
        return TaskGroupVertex.factory(scheduling);
    }

    @Override
    public Future<Void> clearTaskGroup(MemberEndpoint worker, TaskGroupLocation taskGroup) {
        return scheduling.clearTaskGroup(worker, taskGroup);
    }

    @Override
    public ResourceManagerGateway resourceManagerGateway() {
        return scheduling;
    }

    @Override
    public ConnectorArtifactGateway connectorArtifacts() {
        return scheduling;
    }

    @Override
    public JobEventReporter eventReporter() {
        return observability.eventReporter();
    }

    @Override
    public WorkerMetricQueries workerMetrics() {
        return observability.workerMetrics();
    }

    @Override
    public void close() {
        transport.close();
    }
}
