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

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.core.job.ForwardedJobDeployment;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.protocol.MemberClientProtocol.Command;
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;
import org.apache.seatunnel.engine.serializer.java.JavaDeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.JobDispatcher;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.master.JobController;
import org.apache.seatunnel.engine.server.metrics.JobMetricAggregates;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.ProtocolException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionStage;

/**
 * Applies a client request forwarded by another member. Decoding consumes only request fields; the
 * caller verifies the entire frame before calling the returned action. Long-running job commands
 * return the coordinator's future so member dispatch threads remain available.
 */
public final class ForwardedClientCalls {
    private ForwardedClientCalls() {}

    /** Decodes the arguments of one operation without accessing or modifying any engine service. */
    public static Callable<CompletionStage<?>> decode(
            EngineMember member, Command command, DataInputStream in) throws IOException {
        switch (command) {
            case CANCEL:
                long cancelled = in.readLong();
                boolean force = in.readBoolean();
                return () ->
                        force
                                ? member.getCoordinatorService().stopJob(cancelled)
                                : member.getCoordinatorService().cancelJob(cancelled);
            case CHECKPOINT_HISTORY:
                return checkpointHistory(member, in);
            case CHECKPOINT_OVERVIEW:
                long overview = in.readLong();
                return () -> {
                    CheckpointMonitorService monitor = member.getCheckpointMonitorService();
                    return completed(
                            monitor == null ? null : monitor.getOverview(overview).orElse(null));
                };
            case HEALTH:
                return () -> completed(member.getMemberBindings().localHealthMetrics());
            case JOB_CHECKPOINT:
                long restored = in.readLong();
                RestoreMode mode = RestoreMode.fromCode(in.readInt());
                return () ->
                        completed(
                                mode.isRestore()
                                        ? member.getCheckpointService()
                                                .getLatestCheckpointData(
                                                        Long.toString(restored), mode)
                                        : member.getCheckpointService()
                                                .getLatestCheckpointData(Long.toString(restored)));
            case JOB_DETAIL:
                long detail = in.readLong();
                return () ->
                        completed(
                                member.getCoordinatorService()
                                        .getJobHistoryService()
                                        .getJobDetailStateAsString(detail));
            case JOB_INFO:
                long dag = in.readLong();
                return () -> completed(member.getCoordinatorService().getJobDagInfo(dag));
            case JOB_METRICS:
                long metrics = in.readLong();
                return () ->
                        completed(
                                member.getCoordinatorService()
                                        .getJobMetrics(metrics)
                                        .toJsonString());
            case JOB_STATUS:
                long status = in.readLong();
                return () ->
                        completed(member.getCoordinatorService().getJobStatus(status).ordinal());
            case RUNNING_METRICS:
                return () ->
                        completed(
                                JobMetricAggregates.toJsonString(
                                        member.getCoordinatorService().getRunningJobMetrics()));
            case LIST_STATUS:
                return () ->
                        completed(
                                member.getCoordinatorService().getJobHistoryService().listAllJob());
            case PRINT:
                String message = new String(MemberRpcFrame.readBytes(in), StandardCharsets.UTF_8);
                return () -> completed(member.printMessage(message));
            case SAVEPOINT:
                long savepoint = in.readLong();
                return () -> member.getCoordinatorService().triggerSavepoint(savepoint);
            case SUBMIT:
                return submit(member, in);
            case UPLOAD:
                return upload(member, in);
            case WAIT:
                long jobId = in.readLong();
                return () -> {
                    JobDispatcher coordinator = member.getCoordinatorService();
                    JobController running = coordinator.getJobMaster(jobId);
                    if (running != null && !running.getJobMasterCompleteFuture().isDone()) {
                        // The client repeats this read while its released WAIT call remains open.
                        return completed(null);
                    }
                    return coordinator.waitForJobComplete(jobId);
                };
            default:
                throw new ProtocolException("Unsupported client operation " + command);
        }
    }

    private static Callable<CompletionStage<?>> checkpointHistory(
            EngineMember member, DataInputStream in) throws IOException {
        long jobId = in.readLong();
        Integer pipeline = in.readBoolean() ? in.readInt() : null;
        int limit = in.readInt();
        int ordinal = in.readInt();
        if (ordinal >= CheckpointStatus.values().length) {
            throw new ProtocolException("Invalid checkpoint status " + ordinal);
        }
        CheckpointStatus status = ordinal < 0 ? null : CheckpointStatus.values()[ordinal];
        return () -> {
            CheckpointMonitorService monitor = member.getCheckpointMonitorService();
            return completed(
                    monitor == null
                            ? Collections.emptyList()
                            : monitor.getHistory(jobId, pipeline, limit, status));
        };
    }

    private static Callable<CompletionStage<?>> submit(EngineMember member, DataInputStream in)
            throws IOException {
        long jobId = in.readLong();
        boolean savepoint = in.readBoolean();
        byte[] graph = MemberRpcFrame.readBytes(in);
        return () ->
                member.getCoordinatorService()
                        .submitDeployment(
                                jobId,
                                ForwardedJobDeployment.transcode(
                                        graph,
                                        JavaDeploymentPayloadCodec.INSTANCE,
                                        member.getMemberBindings().payloadCodec(),
                                        member.getClassLoaderService()),
                                savepoint);
    }

    private static Callable<CompletionStage<?>> upload(EngineMember member, DataInputStream in)
            throws IOException {
        long jobId = in.readLong();
        ConnectorJarType type = ConnectorJarType.valueOf(in.readUTF());
        String fileName = in.readUTF();
        byte[] id = in.readBoolean() ? MemberRpcFrame.readBytes(in) : null;
        byte[] contents = MemberRpcFrame.readBytes(in);
        return () -> {
            ConnectorJar archive =
                    id == null
                            ? ConnectorJar.createConnectorJar(type, contents, fileName)
                            : ConnectorJar.createConnectorJar(id, type, contents, fileName);
            return completed(member.getConnectorPackageService().storeArchive(jobId, archive));
        };
    }

    private static CompletionStage<?> completed(Object result) {
        return CompletableFuture.completedFuture(result);
    }
}
