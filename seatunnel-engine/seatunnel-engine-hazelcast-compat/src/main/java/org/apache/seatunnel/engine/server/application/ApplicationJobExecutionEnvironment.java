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

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.AbstractJobEnvironment;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.parse.MultipleTableJobConfigParser;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.SeaTunnelServer;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Builds and submits one job on the application master; the caller owns the cluster lifecycle. */
public final class ApplicationJobExecutionEnvironment extends AbstractJobEnvironment {
    private final EngineMember server;
    private final Config seaTunnelJobConfig;
    private final long jobId;
    private final Long restoreSourceJobId;
    private boolean executed;

    /** Constructor retained for clients compiled against the 3.1 member API. */
    public ApplicationJobExecutionEnvironment(
            JobConfig jobConfig,
            Config seaTunnelJobConfig,
            SeaTunnelServer server,
            long jobId,
            Long restoreSourceJobId) {
        this(jobConfig, seaTunnelJobConfig, (EngineMember) server, jobId, restoreSourceJobId);
    }

    public ApplicationJobExecutionEnvironment(
            JobConfig jobConfig,
            Config seaTunnelJobConfig,
            EngineMember server,
            long jobId,
            Long restoreSourceJobId) {
        super(jobConfig, restoreSourceJobId == null ? RestoreMode.NONE : RestoreMode.CHECKPOINT);
        this.server = server;
        this.seaTunnelJobConfig = seaTunnelJobConfig;
        this.jobId = jobId;
        this.restoreSourceJobId = restoreSourceJobId;
        jobConfig.setJobContext(new JobContext(jobId));
    }

    /** Loads the job parser and, when requested, the previous application's checkpoint. */
    @Override
    protected MultipleTableJobConfigParser getJobConfigParser() {
        List<JobPipelineCheckpointData> checkpoints = Collections.emptyList();
        if (restoreMode.isRestore()) {
            checkpoints =
                    server.getCheckpointService()
                            .getLatestCheckpointData(
                                    String.valueOf(restoreSourceJobId), restoreMode);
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
        return parseLocalLogicalDag(server.getClassLoaderService());
    }

    /**
     * Submits the job and returns its native terminal result, without waiting for workers or
     * releasing resources.
     *
     * @param cancellation caller-owned signal; completing it cancels the actual job, including when
     *     submission is still pending. Canceling the returned future alone does not cancel the job.
     */
    public CompletableFuture<JobResult> execute(CompletableFuture<Void> cancellation) {
        if (executed) {
            throw new IllegalStateException("An application job has already been submitted");
        }
        executed = true;
        LogicalDag dag = getLogicalDag();
        return ApplicationJobSubmission.submit(
                server,
                jobId,
                cancellation,
                codec ->
                        new JobDeployment(
                                jobId,
                                jobConfig.getName(),
                                restoreMode,
                                restoreSourceJobId,
                                dag,
                                new ArrayList<>(jarUrls),
                                new ArrayList<>(connectorJarIdentifiers),
                                codec));
    }
}
