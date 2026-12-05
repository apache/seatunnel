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

package org.apache.seatunnel.engine.server.dag.physical;

import org.apache.seatunnel.engine.cluster.ClusterIdGenerator;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.StateTimestampStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastJobStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastStateTimestampStateStore;

import com.hazelcast.cluster.Address;
import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import lombok.NonNull;

import java.net.URL;
import java.util.List;
import java.util.Set;

/** Compatibility constructor for task scheduling integrations compiled against 3.1.0. */
public class PhysicalVertex extends TaskGroupVertex {
    /** Keeps the 3.1.0 vertex class visible to integrations traversing a live physical plan. */
    public static TaskGroupVertex.Factory factory(NodeEngine nodeEngine) {
        return (subTaskGroupIndex,
                parallelism,
                taskGroup,
                clusterIdGenerator,
                pipelineId,
                totalPipelineNum,
                pluginJarsUrls,
                connectorJarIdentifiers,
                jobImmutableInformation,
                initializationTimestamp,
                runningJobStateStore,
                runningJobStateTimestampsStore) ->
                new PhysicalVertex(
                        subTaskGroupIndex,
                        parallelism,
                        taskGroup,
                        clusterIdGenerator,
                        pipelineId,
                        totalPipelineNum,
                        pluginJarsUrls,
                        connectorJarIdentifiers,
                        jobImmutableInformation,
                        initializationTimestamp,
                        nodeEngine,
                        runningJobStateStore,
                        runningJobStateTimestampsStore);
    }

    private PhysicalVertex(
            int subTaskGroupIndex,
            int parallelism,
            @NonNull TaskGroupDefaultImpl taskGroup,
            @NonNull ClusterIdGenerator clusterIdGenerator,
            int pipelineId,
            int totalPipelineNum,
            List<Set<URL>> pluginJarsUrls,
            List<Set<ConnectorJarIdentifier>> connectorJarIdentifiers,
            @NonNull JobDeployment jobImmutableInformation,
            long initializationTimestamp,
            @NonNull NodeEngine nodeEngine,
            @NonNull JobStateStore runningJobStateStore,
            @NonNull StateTimestampStateStore runningJobStateTimestampsStore) {
        super(
                subTaskGroupIndex,
                parallelism,
                taskGroup,
                clusterIdGenerator,
                pipelineId,
                totalPipelineNum,
                pluginJarsUrls,
                connectorJarIdentifiers,
                jobImmutableInformation,
                initializationTimestamp,
                new HazelcastTaskGroupPlacement(nodeEngine),
                runningJobStateStore,
                runningJobStateTimestampsStore);
    }

    /** Entry point retained for callers compiled against SeaTunnel 3.1.0. */
    @Deprecated
    public PhysicalVertex(
            int subTaskGroupIndex,
            int parallelism,
            @NonNull TaskGroupDefaultImpl taskGroup,
            @NonNull FlakeIdGenerator flakeIdGenerator,
            int pipelineId,
            int totalPipelineNum,
            List<Set<URL>> pluginJarsUrls,
            List<Set<ConnectorJarIdentifier>> connectorJarIdentifiers,
            @NonNull JobImmutableInformation jobImmutableInformation,
            long initializationTimestamp,
            @NonNull NodeEngine nodeEngine,
            @NonNull IMap runningJobStateIMap,
            @NonNull IMap runningJobStateTimestampsStore) {
        super(
                subTaskGroupIndex,
                parallelism,
                taskGroup,
                flakeIdGenerator::newId,
                pipelineId,
                totalPipelineNum,
                pluginJarsUrls,
                connectorJarIdentifiers,
                jobImmutableInformation,
                initializationTimestamp,
                new HazelcastTaskGroupPlacement(nodeEngine),
                new HazelcastJobStateStore(runningJobStateIMap),
                new HazelcastStateTimestampStateStore(runningJobStateTimestampsStore));
    }

    /** Builds the original member deployment envelope for 3.1.0 scheduling integrations. */
    public TaskGroupImmutableInformation getTaskGroupImmutableInformation() {
        return TaskGroupImmutableInformation.forWire(super.getTaskGroupDeployment());
    }
    /** Retains the deployment signature used by 3.1.0 scheduling integrations. */
    public TaskDeployState deploy(SlotProfile slot) {
        return super.deploy(slot);
    }

    /** Returns the 3.1.0 view of the worker endpoint. */
    public Address getCurrentExecutionAddress() {
        return HazelcastMemberEndpoints.toAddress(executionEndpoint());
    }

    /** Retains the 3.1.0 job-master method descriptor. */
    public void setJobMaster(JobMaster jobMaster) {
        super.setJobMaster(jobMaster);
    }
}
