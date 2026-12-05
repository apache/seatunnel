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

package org.apache.seatunnel.engine.server.protocol.task;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.compat.hazelcast.HazelcastDeploymentPayloadCodec;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.ForwardedJobDeployment;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobGraphSnapshot;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.hazelcast.compat.LegacyClientRequests;
import org.apache.seatunnel.engine.protocol.MemberClientProtocol.Command;
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;
import org.apache.seatunnel.engine.serializer.java.JavaDeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.ReleasedOperationFailures;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.rpc.MemberClientGateway;

import com.google.gson.reflect.TypeToken;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.SerializationService;

import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/**
 * Encodes SDK arguments at ingress, then recreates the released SDK response on the same member.
 */
final class ForwardedClientRequests implements LegacyClientRequests<CompletableFuture<Object>> {
    private static final Type HISTORY = new TypeToken<List<CheckpointHistoryEntry>>() {}.getType();
    private static final Type CHECKPOINTS =
            new TypeToken<List<JobPipelineCheckpointData>>() {}.getType();
    private static final MemberRpcFrame.Writer EMPTY = out -> {};
    private final SeaTunnelServer member;
    private final MemberEndpoint target;
    private final SerializationService serialization;
    private final MemberClientGateway client;
    private final BooleanSupplier connected;
    private final Function<MemberEndpoint, CompletableFuture<Object>> releasedWait;

    ForwardedClientRequests(
            SeaTunnelServer member,
            MemberEndpoint target,
            SerializationService serialization,
            BooleanSupplier connected,
            Function<MemberEndpoint, CompletableFuture<Object>> releasedWait) {
        this.member = member;
        this.target = target;
        this.serialization = serialization;
        this.client = member.getRpcServices().clients();
        this.connected = connected;
        this.releasedWait = releasedWait;
    }

    private CompletableFuture<Object> request(
            Command command, MemberRpcFrame.Writer args, Type response) {
        return ReleasedOperationFailures.toWire(
                client.request(target, command, args, response), command);
    }

    private CompletableFuture<Object> data(
            Command command, MemberRpcFrame.Writer args, Type response) {
        return request(command, args, response).thenApply(serialization::toData);
    }

    @Override
    public CompletableFuture<Object> cancelJob(long job, boolean force) {
        return request(
                Command.CANCEL,
                out -> {
                    out.writeLong(job);
                    out.writeBoolean(force);
                },
                Void.class);
    }

    @Override
    public CompletableFuture<Object> getCheckpointHistory(
            long job, Integer pipeline, int limit, int status) {
        return data(
                Command.CHECKPOINT_HISTORY,
                out -> {
                    out.writeLong(job);
                    out.writeBoolean(pipeline != null);
                    if (pipeline != null) {
                        out.writeInt(pipeline);
                    }
                    out.writeInt(limit);
                    out.writeInt(status);
                },
                HISTORY);
    }

    @Override
    public CompletableFuture<Object> getCheckpointOverview(long job) {
        return data(
                Command.CHECKPOINT_OVERVIEW, out -> out.writeLong(job), CheckpointOverview.class);
    }

    @Override
    public CompletableFuture<Object> getClusterHealthMetrics() {
        return request(Command.HEALTH, EMPTY, String.class);
    }

    @Override
    public CompletableFuture<Object> getJobCheckpoint(long job, int mode) {
        return data(
                Command.JOB_CHECKPOINT,
                out -> {
                    out.writeLong(job);
                    out.writeInt(mode);
                },
                CHECKPOINTS);
    }

    @Override
    public CompletableFuture<Object> getJobDetailStatus(long job) {
        return request(Command.JOB_DETAIL, out -> out.writeLong(job), String.class);
    }

    @Override
    public CompletableFuture<Object> getJobInfo(long job) {
        return request(Command.JOB_INFO, out -> out.writeLong(job), JobGraphSnapshot.class)
                .thenApply(
                        graph -> serialization.toData(JobDAGInfo.from((JobGraphSnapshot) graph)));
    }

    @Override
    public CompletableFuture<Object> getJobMetrics(long job) {
        return request(Command.JOB_METRICS, out -> out.writeLong(job), String.class);
    }

    @Override
    public CompletableFuture<Object> getJobStatus(long job) {
        return request(Command.JOB_STATUS, out -> out.writeLong(job), Integer.class);
    }

    @Override
    public CompletableFuture<Object> getRunningJobMetrics() {
        return request(Command.RUNNING_METRICS, EMPTY, String.class);
    }

    @Override
    public CompletableFuture<Object> listJobStatus() {
        return request(Command.LIST_STATUS, EMPTY, String.class);
    }

    @Override
    public CompletableFuture<Object> printMessage(String message) {
        return request(
                Command.PRINT,
                out -> MemberRpcFrame.writeBytes(out, message.getBytes(StandardCharsets.UTF_8)),
                String.class);
    }

    @Override
    public CompletableFuture<Object> savePointJob(long job) {
        return request(Command.SAVEPOINT, out -> out.writeLong(job), Void.class);
    }

    @Override
    public CompletableFuture<Object> submitJob(long job, Data deployment, boolean restore) {
        return request(
                Command.SUBMIT,
                out -> {
                    out.writeLong(job);
                    out.writeBoolean(restore);
                    MemberRpcFrame.writeBytes(
                            out,
                            ForwardedJobDeployment.transcode(
                                    deployment.toByteArray(),
                                    new HazelcastDeploymentPayloadCodec(serialization),
                                    JavaDeploymentPayloadCodec.INSTANCE,
                                    member.getClassLoaderService()));
                },
                Void.class);
    }

    @Override
    public CompletableFuture<Object> uploadConnectorJar(long job, Data legacy) {
        ConnectorJar archive = serialization.toObject(legacy);
        return data(
                Command.UPLOAD,
                out -> {
                    out.writeLong(job);
                    out.writeUTF(archive.getType().name());
                    out.writeUTF(archive.getFileName());
                    byte[] id = archive.getConnectorJarID();
                    out.writeBoolean(id != null);
                    if (id != null) {
                        MemberRpcFrame.writeBytes(out, id);
                    }
                    MemberRpcFrame.writeBytes(out, archive.getData());
                },
                ConnectorJarIdentifier.class);
    }

    @Override
    public CompletableFuture<Object> waitForJobComplete(long job) {
        CompletableFuture<Object> result = new CompletableFuture<>();
        poll(job, target, result);
        return result;
    }

    // One bounded read per poll keeps long-running streaming jobs independent of the carrier's
    // request deadline. Only reads repeat. Cancellation of the SDK connection stops polling.
    private void poll(long job, MemberEndpoint coordinator, CompletableFuture<Object> result) {
        if (result.isDone()) {
            return;
        }
        if (!connected.getAsBoolean()) {
            result.completeExceptionally(new CancellationException("SDK connection closed"));
            return;
        }
        client.request(coordinator, Command.WAIT, out -> out.writeLong(job), JobResult.class)
                .whenComplete(
                        (reply, failure) -> {
                            if (failure != null) {
                                result.completeExceptionally(failure);
                            } else if (reply != null) {
                                try {
                                    result.complete(serialization.toData(reply));
                                } catch (RuntimeException conversion) {
                                    result.completeExceptionally(conversion);
                                }
                            } else {
                                CompletableFuture.delayedExecutor(1, TimeUnit.SECONDS)
                                        .execute(() -> continueWait(job, result));
                            }
                        });
    }

    private void continueWait(long job, CompletableFuture<Object> result) {
        try {
            if (!connected.getAsBoolean()) {
                result.completeExceptionally(new CancellationException("SDK connection closed"));
                return;
            }
            MemberEndpoint elected = member.getClusterBackend().coordinatorEndpoint();
            if (elected == null) {
                throw member.getClusterBackend()
                        .coordinatorUnavailable(
                                "No coordinator available while waiting for job " + job);
            }
            if (member.getMemberBindings().supportsMemberFrames(elected)) {
                poll(job, elected, result);
            } else {
                // A released coordinator took over while this read was pending. Its response
                // already carries the SDK's original Data representation.
                releasedWait
                        .apply(elected)
                        .whenComplete(
                                (value, failure) -> {
                                    if (failure == null) {
                                        result.complete(value);
                                    } else {
                                        result.completeExceptionally(failure);
                                    }
                                });
            }
        } catch (RuntimeException election) {
            result.completeExceptionally(election);
        }
    }
}
