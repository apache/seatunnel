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

package org.apache.seatunnel.engine.server.rest;

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;
import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.metadata.MetadataConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.AbstractJobEnvironment;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.parse.MultipleTableJobConfigParser;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.rest.service.RestJobGateway;
import org.apache.seatunnel.engine.server.rest.service.hazelcast.HazelcastRestServices;

import com.hazelcast.instance.impl.Node;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class RestJobExecutionEnvironment extends AbstractJobEnvironment {
    private final Config seaTunnelJobConfig;

    private final RestJobGateway jobs;

    private final Long jobId;

    private final EngineMember seaTunnelServer;

    private final RestoreMode restoreMode;

    private final Long restoreSourceJobId;

    /** Constructor retained for clients compiled against the 3.1 member API. */
    public RestJobExecutionEnvironment(
            SeaTunnelServer seaTunnelServer,
            JobConfig jobConfig,
            Config seaTunnelJobConfig,
            Node node,
            boolean isStartWithSavePoint,
            Long jobId) {
        this(
                seaTunnelServer,
                jobConfig,
                seaTunnelJobConfig,
                node,
                isStartWithSavePoint ? RestoreMode.SAVEPOINT : RestoreMode.NONE,
                isStartWithSavePoint ? jobId : null,
                jobId);
    }

    public RestJobExecutionEnvironment(
            SeaTunnelServer seaTunnelServer,
            JobConfig jobConfig,
            Config seaTunnelJobConfig,
            Node node,
            RestoreMode restoreMode,
            Long restoreSourceJobId) {
        this(
                seaTunnelServer,
                jobConfig,
                seaTunnelJobConfig,
                node,
                restoreMode,
                restoreSourceJobId,
                null);
    }

    public RestJobExecutionEnvironment(
            SeaTunnelServer seaTunnelServer,
            JobConfig jobConfig,
            Config seaTunnelJobConfig,
            Node node,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            Long jobId) {
        this(
                seaTunnelServer,
                jobConfig,
                seaTunnelJobConfig,
                HazelcastRestServices.jobGateway(node.getNodeEngine(), seaTunnelServer),
                restoreMode,
                restoreSourceJobId,
                jobId);
    }

    public RestJobExecutionEnvironment(
            EngineMember seaTunnelServer,
            JobConfig jobConfig,
            Config seaTunnelJobConfig,
            RestJobGateway jobs,
            boolean isStartWithSavePoint,
            Long jobId) {
        this(
                seaTunnelServer,
                jobConfig,
                seaTunnelJobConfig,
                jobs,
                isStartWithSavePoint ? RestoreMode.SAVEPOINT : RestoreMode.NONE,
                isStartWithSavePoint ? jobId : null,
                jobId);
    }

    public RestJobExecutionEnvironment(
            EngineMember seaTunnelServer,
            JobConfig jobConfig,
            Config seaTunnelJobConfig,
            RestJobGateway jobs,
            RestoreMode restoreMode,
            Long restoreSourceJobId) {
        this(
                seaTunnelServer,
                jobConfig,
                seaTunnelJobConfig,
                jobs,
                restoreMode,
                restoreSourceJobId,
                null);
    }

    public RestJobExecutionEnvironment(
            EngineMember seaTunnelServer,
            JobConfig jobConfig,
            Config seaTunnelJobConfig,
            RestJobGateway jobs,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            Long jobId) {
        super(jobConfig, restoreMode);
        this.seaTunnelServer = seaTunnelServer;
        this.seaTunnelJobConfig = seaTunnelJobConfig;
        this.jobs = jobs;
        this.restoreMode = restoreMode == null ? RestoreMode.NONE : restoreMode;
        this.restoreSourceJobId = restoreSourceJobId;
        this.jobId =
                RestJobSubmission.resolveJobId(
                        seaTunnelServer, this.restoreMode, restoreSourceJobId, jobId);
        this.jobConfig.setJobContext(new JobContext(this.jobId));
    }

    public Long getJobId() {
        return jobId;
    }

    @VisibleForTesting
    @Override
    public LogicalDag getLogicalDag() {
        return parseLocalLogicalDag(seaTunnelServer.getClassLoaderService());
    }

    @Override
    protected MultipleTableJobConfigParser getJobConfigParser() {
        List<JobPipelineCheckpointData> pipelineCheckpoints = Collections.emptyList();
        if (restoreMode.isRestore()) {
            LOGGER.info(
                    String.format("Start with %s, get checkpoint state from server", restoreMode));
            pipelineCheckpoints = loadPipelineCheckpointsFromMasterNode();
            if (pipelineCheckpoints == null || pipelineCheckpoints.isEmpty()) {
                throw new IllegalArgumentException(
                        "No checkpoint found for jobId="
                                + jobConfig.getJobContext().getJobId()
                                + ", restoreMode="
                                + restoreMode
                                + ", restoreSourceJobId="
                                + restoreSourceJobId);
            }
        }
        MetadataConfig metaDataConfig =
                seaTunnelServer.getSeaTunnelConfig().getEngineConfig().getMetadataConfig();
        return new MultipleTableJobConfigParser(
                seaTunnelJobConfig,
                idGenerator,
                jobConfig,
                commonPluginJars,
                restoreMode.isRestore(),
                pipelineCheckpoints,
                metaDataConfig);
    }

    private List<JobPipelineCheckpointData> loadPipelineCheckpointsFromMasterNode() {
        return RestJobSubmission.loadCheckpoints(
                seaTunnelServer, jobs, restoreMode, restoreSourceJobId);
    }

    public JobImmutableInformation build() {
        return JobImmutableInformation.forWire(buildDeployment());
    }

    public JobDeployment buildDeployment() {
        return new JobDeployment(
                Long.parseLong(jobConfig.getJobContext().getJobId()),
                jobConfig.getName(),
                restoreMode,
                restoreSourceJobId,
                getLogicalDag(),
                new ArrayList<>(jarUrls),
                new ArrayList<>(connectorJarIdentifiers),
                jobs.payloadCodec());
    }
}
