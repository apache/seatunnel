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
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;
import org.apache.seatunnel.engine.protocol.SchedulingProtocol;
import org.apache.seatunnel.engine.protocol.SchedulingProtocol.Command;
import org.apache.seatunnel.engine.rpc.MemberRpcCaller;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.serializer.java.JavaDeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.dag.physical.TaskGroupPlacement;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerGateway;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;
import org.apache.seatunnel.engine.server.service.jar.ConnectorArtifactGateway;
import org.apache.seatunnel.engine.server.service.slot.SlotAllocationResult;
import org.apache.seatunnel.engine.server.service.slot.WorkerSlots;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;
import org.apache.seatunnel.engine.server.task.TaskGroupDeployment;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.ProtocolException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;

/** Routes slot, deployment, and connector-cache operations to their current member endpoint. */
public final class MemberSchedulingGateway
        implements ResourceManagerGateway, ConnectorArtifactGateway, TaskGroupPlacement {
    private final EngineMember member;
    private final MemberRpcTransport transport;
    private final Function<MemberEndpoint, MemberEndpoint> rpcEndpoints;

    public MemberSchedulingGateway(
            EngineMember member,
            MemberRpcTransport transport,
            Function<MemberEndpoint, MemberEndpoint> rpcEndpoints) {
        this.member = member;
        this.transport = transport;
        this.rpcEndpoints = rpcEndpoints;
    }

    @Override
    public MemberEndpoint localEndpoint() {
        return member.getClusterBackend().localEndpoint();
    }

    @Override
    public MemberEndpoint coordinatorEndpoint() {
        return member.getClusterBackend().coordinatorEndpoint();
    }

    @Override
    public List<MemberEndpoint> memberEndpoints() {
        return member.getClusterBackend().memberEndpoints();
    }

    @Override
    public boolean containsMember(String host, int port) {
        return member.getClusterBackend().containsMember(host, port);
    }

    @Override
    public CompletableFuture<Void> heartbeat(WorkerResources worker) {
        return call(
                coordinatorEndpoint(),
                Command.HEARTBEAT,
                out -> SchedulingProtocol.writeWorker(out, worker),
                in -> null);
    }

    @Override
    public CompletableFuture<WorkerResources> syncWorker(MemberEndpoint endpoint) {
        return call(endpoint, Command.SYNC, out -> {}, SchedulingProtocol::readWorker);
    }

    @Override
    public CompletableFuture<Void> resetWorker(WorkerResources worker) {
        return call(worker.endpoint(), Command.RESET, out -> {}, in -> null);
    }

    @Override
    public CompletableFuture<SlotAllocationResult> requestSlot(
            long jobId, ResourceProfile resource, WorkerResources worker) {
        return call(
                worker.endpoint(),
                Command.RESERVE,
                out -> {
                    out.writeLong(jobId);
                    SchedulingProtocol.writeResource(out, resource);
                },
                in ->
                        new SlotAllocationResult(
                                SchedulingProtocol.readWorker(in),
                                SchedulingProtocol.readSlot(in, true)));
    }

    @Override
    public CompletableFuture<WorkerResources> releaseSlot(long jobId, SlotAllocation slot) {
        return call(
                slot.workerEndpoint(),
                Command.RELEASE,
                out -> {
                    out.writeLong(jobId);
                    SchedulingProtocol.writeSlot(out, slot);
                },
                SchedulingProtocol::readWorker);
    }

    @Override
    public void install(
            MemberEndpoint target, ConnectorJar archive, ConnectorJarIdentifier identifier) {
        call(
                        target,
                        Command.INSTALL_JAR,
                        out -> {
                            SchedulingProtocol.writeJarId(out, identifier);
                            MemberRpcFrame.writeBytes(out, archive.getData());
                        },
                        in -> null)
                .join();
    }

    @Override
    public void requestDeletion(MemberEndpoint target, ConnectorJarIdentifier identifier) {
        call(
                        target,
                        Command.DELETE_JAR,
                        out -> SchedulingProtocol.writeJarId(out, identifier),
                        in -> null)
                .join();
    }

    @Override
    public MemberEndpoint owner(TaskGroupLocation group) {
        Map<TaskGroupLocation, ? extends SlotAllocation> slots =
                member.getEngineContext()
                        .getStateStores()
                        .slotProfileStateStore()
                        .get(group.getPipelineLocation());
        SlotAllocation slot = slots == null ? null : slots.get(group);
        return slot == null ? null : slot.workerEndpoint();
    }

    @Override
    public boolean isMember(MemberEndpoint endpoint) {
        return containsMember(endpoint.getHost(), endpoint.getPort());
    }

    @Override
    public boolean isLocal(SlotAllocation slot) {
        return localEndpoint().equals(slot.workerEndpoint());
    }

    @Override
    public DeploymentPayloadCodec payloadCodec() {
        return JavaDeploymentPayloadCodec.INSTANCE;
    }

    @Override
    public boolean isExecuting(MemberEndpoint endpoint, TaskGroupLocation group)
            throws InterruptedException, ExecutionException {
        return call(
                        endpoint,
                        Command.IS_EXECUTING,
                        out -> SchedulingProtocol.writeGroup(out, group),
                        DataInputStream::readBoolean)
                .get();
    }

    @Override
    public TaskDeployState deployLocal(SlotAllocation slot, TaskGroupDeployment deployment) {
        return member.getSlotService()
                .getSlotContext(slot)
                .getTaskExecutionService()
                .deployTask(deployment, JavaDeploymentPayloadCodec.INSTANCE);
    }

    @Override
    public TaskDeployState deployRemote(SlotAllocation slot, TaskGroupDeployment deployment)
            throws InterruptedException, ExecutionException {
        return call(
                        slot.workerEndpoint(),
                        Command.DEPLOY,
                        out -> {
                            SchedulingProtocol.writeSlot(out, slot);
                            MemberRpcFrame.writeBytes(out, payloadCodec().encode(deployment));
                        },
                        in ->
                                in.readBoolean()
                                        ? TaskDeployState.success()
                                        : new TaskDeployState(false, readMessage(in)))
                .get();
    }

    private static String readMessage(DataInputStream in) throws IOException {
        return new String(MemberRpcFrame.readBytes(in), StandardCharsets.UTF_8);
    }

    @Override
    public void cancel(MemberEndpoint endpoint, TaskGroupLocation group)
            throws ExecutionException, InterruptedException {
        call(endpoint, Command.CANCEL, out -> SchedulingProtocol.writeGroup(out, group), in -> null)
                .get();
    }

    /** Completes when the worker has removed the finished group's execution context. */
    public CompletableFuture<Void> clearTaskGroup(
            MemberEndpoint endpoint, TaskGroupLocation group) {
        return call(
                endpoint,
                Command.CLEAR,
                out -> SchedulingProtocol.writeGroup(out, group),
                in -> null);
    }

    @FunctionalInterface
    private interface Reply<T> {
        /** Reads the value of a single operation's successful reply. */
        T read(DataInputStream in) throws IOException;
    }

    private <T> CompletableFuture<T> call(
            MemberEndpoint target, Command command, MemberRpcFrame.Writer body, Reply<T> reply) {
        try {
            MemberEndpoint address =
                    rpcEndpoints.apply(
                            Objects.requireNonNull(target, "No RPC destination for " + command));
            byte[] frame = MemberRpcFrame.encode(SchedulingProtocol.MAGIC, command.id(), body);
            return new CompletableFuture<>(
                    transport
                            .request(address, frame)
                            .thenApply(
                                    bytes -> {
                                        try {
                                            MemberRpcFrame.Reader response =
                                                    MemberRpcFrame.open(
                                                            bytes, SchedulingProtocol.MAGIC);
                                            if (response.command() != command.id()) {
                                                throw new ProtocolException(
                                                        "Unexpected scheduling response");
                                            }
                                            T value = reply.read(response.input());
                                            response.end();
                                            return value;
                                        } catch (IOException failure) {
                                            throw new CompletionException(failure);
                                        }
                                    }));
        } catch (RuntimeException | IOException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    /** Recognizes this service before the member dispatches an authenticated frame. */
    public static boolean handles(byte[] frame) {
        return MemberRpcFrame.matches(frame, SchedulingProtocol.MAGIC);
    }

    /** Executes a single validated request on its destination and returns the matching reply. */
    public static CompletionStage<byte[]> handle(EngineMember member, byte[] frame)
            throws IOException {
        MemberRpcFrame.Reader request = MemberRpcFrame.open(frame, SchedulingProtocol.MAGIC);
        Command command = Command.fromId(request.command());
        if (command != Command.HEARTBEAT
                && command != Command.SYNC
                && command != Command.IS_EXECUTING) {
            MemberRpcCaller.requireCoordinator(member.getClusterBackend());
        }
        DataInputStream in = request.input();
        MemberRpcFrame.Writer reply = out -> {};
        switch (command) {
            case SYNC:
                request.end();
                WorkerSlots slots = member.getSlotService();
                WorkerResources available = slots == null ? null : slots.getWorkerProfile();
                reply = out -> SchedulingProtocol.writeWorker(out, available);
                break;
            case RESET:
                request.end();
                member.getSlotService().reset();
                break;
            case HEARTBEAT:
                WorkerResources worker = SchedulingProtocol.readWorker(in);
                request.end();
                MemberEndpoint reporter = Objects.requireNonNull(worker, "worker").endpoint();
                MemberRpcCaller.require(
                        reporter, member.getClusterBackend().rpcCertificateFingerprint(reporter));
                member.getCoordinatorService().getResourceManager().registerWorker(worker);
                break;
            case RESERVE:
                long owner = in.readLong();
                ResourceProfile capacity = SchedulingProtocol.readResource(in);
                request.end();
                SlotAllocationResult result = member.getSlotService().requestSlot(owner, capacity);
                reply =
                        out -> {
                            SchedulingProtocol.writeWorker(out, result.getWorkerProfile());
                            SchedulingProtocol.writeSlot(out, result.getSlotProfile());
                        };
                break;
            case RELEASE:
                long jobId = in.readLong();
                SlotAllocation oldSlot = SchedulingProtocol.readSlot(in, true);
                request.end();
                try {
                    member.getSlotService().releaseSlot(jobId, Objects.requireNonNull(oldSlot));
                } catch (WrongTargetSlotException stale) {
                    // A repeated release of a stale allocation still returns the current inventory.
                }
                WorkerResources current = member.getSlotService().getWorkerProfile();
                reply = out -> SchedulingProtocol.writeWorker(out, current);
                break;
            case INSTALL_JAR:
                ConnectorJarIdentifier jar = SchedulingProtocol.readJarId(in);
                byte[] archive = MemberRpcFrame.readBytes(in);
                request.end();
                if (member.getTaskExecutionService() != null) {
                    member.getTaskExecutionService()
                            .getServerConnectorPackageClient()
                            .storageConnectorJarFile(archive, jar);
                }
                break;
            case DELETE_JAR:
                ConnectorJarIdentifier deleted = SchedulingProtocol.readJarId(in);
                request.end();
                if (member.getTaskExecutionService() != null) {
                    member.getTaskExecutionService()
                            .getServerConnectorPackageClient()
                            .deleteConnectorJar(deleted);
                }
                break;
            case DEPLOY:
                SlotAllocation allocation = SchedulingProtocol.readSlot(in, true);
                byte[] deployment = MemberRpcFrame.readBytes(in);
                request.end();
                TaskDeployState state =
                        member.getSlotService()
                                .getSlotContext(Objects.requireNonNull(allocation))
                                .getTaskExecutionService()
                                .deployTask(deployment, JavaDeploymentPayloadCodec.INSTANCE);
                reply =
                        out -> {
                            out.writeBoolean(state.isSuccess());
                            if (!state.isSuccess()) {
                                MemberRpcFrame.writeBytes(
                                        out,
                                        state.getThrowableMsg().getBytes(StandardCharsets.UTF_8));
                            }
                        };
                break;
            case IS_EXECUTING:
                TaskGroupLocation probe = SchedulingProtocol.readGroup(in);
                request.end();
                boolean active = TaskGroupQueryService.isExecuting(member, probe);
                reply = out -> out.writeBoolean(active);
                break;
            case CANCEL:
                TaskGroupLocation cancel = SchedulingProtocol.readGroup(in);
                request.end();
                member.getTaskExecutionService().cancelTaskGroup(cancel);
                break;
            case CLEAR:
                TaskGroupLocation clean = SchedulingProtocol.readGroup(in);
                request.end();
                member.getTaskExecutionService().notifyCleanTaskGroupContext(clean);
                break;
            default:
                throw new ProtocolException("Unsupported scheduling request " + command);
        }
        return CompletableFuture.completedFuture(
                MemberRpcFrame.encode(SchedulingProtocol.MAGIC, command.id(), reply));
    }
}
