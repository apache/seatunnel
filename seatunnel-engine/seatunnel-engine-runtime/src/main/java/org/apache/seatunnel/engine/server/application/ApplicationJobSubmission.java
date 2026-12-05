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

package org.apache.seatunnel.engine.server.application;

import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.parse.JobPlan;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.JobDispatcher;
import org.apache.seatunnel.engine.server.MemberJobPlanner;

import java.util.concurrent.CancellationException;
import java.util.function.Function;

/** Submits a localized application job and follows its native completion on the coordinator. */
public final class ApplicationJobSubmission {
    private ApplicationJobSubmission() {}

    static CompletableFuture<JobResult> execute(
            EngineMember server,
            JobSettings settings,
            Config definition,
            long jobId,
            Long restoreSourceJobId,
            CompletableFuture<Void> cancellation) {
        RestoreMode mode = restoreSourceJobId == null ? RestoreMode.NONE : RestoreMode.CHECKPOINT;
        JobPlan plan =
                MemberJobPlanner.plan(
                        server,
                        settings,
                        definition,
                        jobId,
                        mode,
                        restoreSourceJobId,
                        () ->
                                server.getCheckpointService()
                                        .getLatestCheckpointData(
                                                String.valueOf(restoreSourceJobId), mode));
        return submit(
                server,
                jobId,
                cancellation,
                codec -> plan.deployment(settings.getName(), mode, restoreSourceJobId, codec));
    }

    /** Checks for cancellation after planning and before encoding the connector payloads. */
    public static CompletableFuture<JobResult> submit(
            EngineMember server,
            long jobId,
            CompletableFuture<Void> cancellation,
            Function<DeploymentPayloadCodec, JobDeployment> deployment) {
        if (cancellation.isDone()) {
            throw new CancellationException("Application stopped before job submission");
        }
        DeploymentPayloadCodec codec = server.getMemberBindings().payloadCodec();
        JobDeployment job = deployment.apply(codec);
        JobDispatcher coordinator = server.getCoordinatorService();
        CompletableFuture<Void> submitted =
                coordinator.submitDeployment(jobId, codec.encode(job), job.isStartWithSavePoint());
        CompletableFuture<JobResult> result =
                new CompletableFuture<>(
                        submitted.thenCompose(ignored -> coordinator.waitForJobComplete(jobId)));
        // Cancellation must follow submission acknowledgement: cancelJob is a no-op before the
        // coordinator registers the job. The returned result still tracks native job termination.
        cancellation
                .thenCompose(ignored -> submitted)
                .thenCompose(ignored -> coordinator.cancelJob(jobId))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                result.completeExceptionally(failure);
                            }
                        });
        return result;
    }
}
