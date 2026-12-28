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
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.ImmutablePair;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.metadata.MetadataConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.AbstractJobEnvironment;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.parse.MultipleTableJobConfigParser;
import org.apache.seatunnel.engine.server.CoordinatorHost;
import org.apache.seatunnel.engine.server.SeaTunnelServer;

import com.hazelcast.instance.impl.Node;

import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public class RestJobExecutionEnvironment extends AbstractJobEnvironment {
    private final Config seaTunnelJobConfig;

    private final RestNodeContext nodeContext;

    private final Long jobId;

    private final CoordinatorHost coordinatorHost;

    private final RestoreMode restoreMode;

    private final Long restoreSourceJobId;

    public RestJobExecutionEnvironment(
            SeaTunnelServer seaTunnelServer,
            JobConfig jobConfig,
            Config seaTunnelJobConfig,
            Node node,
            boolean isStartWithSavePoint,
            Long jobId) {
        this(
                seaTunnelServer,
                HazelcastRestNodeContext.of(node.getNodeEngine()),
                jobConfig,
                seaTunnelJobConfig,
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
                HazelcastRestNodeContext.of(node.getNodeEngine()),
                jobConfig,
                seaTunnelJobConfig,
                restoreMode,
                restoreSourceJobId,
                null);
    }

    public RestJobExecutionEnvironment(
            CoordinatorHost coordinatorHost,
            RestNodeContext nodeContext,
            JobConfig jobConfig,
            Config seaTunnelJobConfig,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            Long jobId) {
        super(jobConfig, restoreMode);
        this.coordinatorHost = coordinatorHost;
        this.seaTunnelJobConfig = seaTunnelJobConfig;
        this.nodeContext = nodeContext;
        this.restoreMode = restoreMode == null ? RestoreMode.NONE : restoreMode;
        this.restoreSourceJobId = restoreSourceJobId;
        Long finalJobId = jobId;
        if (this.restoreMode == RestoreMode.SAVEPOINT) {
            finalJobId = restoreSourceJobId;
        } else if (finalJobId == null) {
            finalJobId = nodeContext.newJobId();
        }
        this.jobConfig.setJobContext(new JobContext(Objects.requireNonNull(finalJobId)));
        this.jobId = Long.valueOf(this.jobConfig.getJobContext().getJobId());
    }

    /** Creates the environment on a Hazelcast member. */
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
                HazelcastRestNodeContext.of(node.getNodeEngine()),
                jobConfig,
                seaTunnelJobConfig,
                restoreMode,
                restoreSourceJobId,
                jobId);
    }

    public Long getJobId() {
        return jobId;
    }

    @VisibleForTesting
    @Override
    public LogicalDag getLogicalDag() {
        ImmutablePair<List<Action>, Set<URL>> immutablePair =
                getJobConfigParser().parse(nodeContext.classLoaderService());
        actions.addAll(immutablePair.getLeft());
        jarUrls.addAll(commonPluginJars);
        jarUrls.addAll(immutablePair.getRight());
        actions.forEach(
                action -> {
                    addCommonPluginJarsToAction(
                            action, new HashSet<>(commonPluginJars), Collections.emptySet());
                });
        return getLogicalDagGenerator().generate();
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
                nodeContext.seaTunnelConfig().getEngineConfig().getMetadataConfig();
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
        if (coordinatorHost != null
                && coordinatorHost.isMasterNode()
                && coordinatorHost.getCheckpointService() != null) {
            if (restoreMode.isRestore()) {
                return coordinatorHost
                        .getCheckpointService()
                        .getLatestCheckpointData(String.valueOf(restoreSourceJobId), restoreMode);
            }
            throw new IllegalStateException(
                    "Unsupported restore mode for checkpoint loading: " + restoreMode);
        }

        try {
            return nodeContext.checkpointData(restoreSourceJobId, restoreMode);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to get checkpoint data from master node, restoreSourceJobId="
                            + restoreSourceJobId,
                    e);
        }
    }

    public JobImmutableInformation build() {
        return new JobImmutableInformation(
                Long.parseLong(jobConfig.getJobContext().getJobId()),
                jobConfig.getName(),
                restoreMode,
                restoreSourceJobId,
                nodeContext.taskPayloadSerializer(),
                getLogicalDag(),
                new ArrayList<>(jarUrls),
                new ArrayList<>(connectorJarIdentifiers));
    }
}
