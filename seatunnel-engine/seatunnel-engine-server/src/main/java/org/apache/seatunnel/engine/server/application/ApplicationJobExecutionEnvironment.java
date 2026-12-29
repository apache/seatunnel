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
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.ImmutablePair;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.spec.JobSpecification;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.AbstractJobEnvironment;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.parse.MultipleTableJobConfigParser;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;

import com.hazelcast.internal.serialization.Data;
import lombok.extern.slf4j.Slf4j;

import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;

/**
 * Builds and submits one native job on the application master. Each environment has its own job
 * context, parser inputs and DAG. {@link ApplicationJobManager} owns the shared workers and the
 * application outcome.
 *
 * <p>The manager calls {@link #prepare()} on a preparation thread. After every job is ready, the
 * application thread calls {@link #execute(CompletableFuture)} in submission order. Callers
 * submitting a job directly can use {@code execute} without a separate preparation step.
 */
@Slf4j
public final class ApplicationJobExecutionEnvironment extends AbstractJobEnvironment {
    private final SeaTunnelServer server;
    private final Config seaTunnelJobConfig;
    private final long jobId;
    private final Long restoreSourceJobId;
    // Held only between preparation and submission. The coordinator then owns the serialized DAG.
    private Data jobData;
    private CompletableFuture<Void> cancellation;
    private CompletableFuture<JobResult> result;

    /** Binds the resolved job configuration and native execution ID to this master. */
    public ApplicationJobExecutionEnvironment(
            JobConfig jobConfig,
            Config seaTunnelJobConfig,
            SeaTunnelServer server,
            long jobId,
            Long restoreSourceJobId) {
        super(jobConfig, restoreMode(jobId, restoreSourceJobId));
        this.server = server;
        this.seaTunnelJobConfig = seaTunnelJobConfig;
        this.jobId = jobId;
        this.restoreSourceJobId = restoreSourceJobId;
        jobConfig.setJobContext(new JobContext(jobId));
    }

    /**
     * Selects the native restore mode from the resolved job identity. Only {@link
     * JobSpecification#resumeFromSavepoint()} can reuse a source ID. A checkpoint restore reads the
     * previous job's state and writes future checkpoints under a new ID.
     */
    private static RestoreMode restoreMode(long jobId, Long sourceJobId) {
        if (sourceJobId == null) {
            return RestoreMode.NONE;
        }
        if (sourceJobId == jobId) {
            return RestoreMode.SAVEPOINT;
        }
        return RestoreMode.CHECKPOINT;
    }

    /**
     * Loads the restore state once for the parser. An explicit restore with no usable state must
     * fail before submission because a fresh start could replay committed data.
     */
    @Override
    protected MultipleTableJobConfigParser getJobConfigParser() {
        List<JobPipelineCheckpointData> checkpoints = Collections.emptyList();
        if (restoreMode.isRestore()) {
            checkpoints =
                    server.getCheckpointService()
                            .getLatestCheckpointData(restoreSourceJobId.toString(), restoreMode);
            if (checkpoints == null || checkpoints.isEmpty()) {
                throw new IllegalArgumentException(
                        "No checkpoint found for jobId="
                                + jobId
                                + ", restoreMode="
                                + restoreMode
                                + ", restoreSourceJobId="
                                + restoreSourceJobId);
            }
        }
        return new MultipleTableJobConfigParser(
                seaTunnelJobConfig,
                idGenerator,
                jobConfig,
                commonPluginJars,
                restoreMode.isRestore(),
                checkpoints,
                server.getSeaTunnelConfig().getEngineConfig().getMetadataConfig());
    }

    /** Builds the DAG using the application distribution's local connector and plugin jars. */
    @Override
    public LogicalDag getLogicalDag() {
        ImmutablePair<List<Action>, Set<URL>> parsed =
                getJobConfigParser().parse(server.getClassLoaderService());
        actions.addAll(parsed.getLeft());
        jarUrls.addAll(commonPluginJars);
        jarUrls.addAll(parsed.getRight());
        actions.forEach(
                action ->
                        addCommonPluginJarsToAction(
                                action, new HashSet<>(commonPluginJars), Collections.emptySet()));
        return getLogicalDagGenerator().generate();
    }

    /** Builds the coordinator payload without reserving slots or submitting the job. */
    void prepare() {
        LogicalDag dag = getLogicalDag();
        JobImmutableInformation information =
                new JobImmutableInformation(
                        jobId,
                        jobConfig.getName(),
                        restoreMode,
                        restoreSourceJobId,
                        server.getNodeEngine().getSerializationService(),
                        dag,
                        new ArrayList<>(jarUrls),
                        new ArrayList<>(connectorJarIdentifiers));
        jobData = server.getNodeEngine().toData(information);
        // Other jobs may still be preparing. Release the action graph as soon as it is encoded.
        actions.clear();
    }

    /**
     * Submits the job once. The coordinator registers the job asynchronously, so both result
     * tracking and cancellation must wait for the submission acknowledgement.
     *
     * @param cancellation caller-owned signal that requests cancellation of the native job
     * @return the native terminal result, or an exceptional future if submission or tracking fails
     */
    public CompletableFuture<JobResult> execute(CompletableFuture<Void> cancellation) {
        if (this.cancellation != null) {
            throw new IllegalStateException("An application job has already been submitted");
        }
        this.cancellation = Objects.requireNonNull(cancellation, "cancellation");
        if (jobData == null) {
            prepare();
        }
        if (cancellation.isDone()) {
            throw new CancellationException("Application stopped before job submission");
        }
        log.info("Starting application job {} with restore source {}", jobId, restoreSourceJobId);
        CoordinatorService coordinator = server.getCoordinatorService();
        CompletableFuture<Void> submitted =
                coordinator.submitJob(jobId, jobData, isStartWithSavePoint);
        jobData = null;
        result =
                new CompletableFuture<>(
                        submitted.thenCompose(ignored -> coordinator.waitForJobComplete(jobId)));
        // An early cancelJob would be ignored for an unknown ID. Even after cancellation is
        // acknowledged, keep waiting for the terminal result before releasing shared workers.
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

    long getJobId() {
        return jobId;
    }

    /** Returns null if startup failed before this job was submitted. */
    CompletableFuture<JobResult> getResultFuture() {
        return result;
    }

    /** Signals cancellation once. The manager waits for all pending results together. */
    void cancel() {
        if (cancellation != null) {
            cancellation.complete(null);
        }
    }
}
