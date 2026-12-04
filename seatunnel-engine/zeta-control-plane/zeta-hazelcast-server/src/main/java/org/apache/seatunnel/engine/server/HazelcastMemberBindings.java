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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointTaskGateway;
import org.apache.seatunnel.engine.server.checkpoint.hazelcast.HazelcastCheckpointTaskGateway;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.hazelcast.HazelcastEngineStateStores;
import org.apache.seatunnel.engine.server.event.HazelcastJobEventReporter;
import org.apache.seatunnel.engine.server.event.JobEventReporter;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.rest.service.RestServices;
import org.apache.seatunnel.engine.server.rest.service.hazelcast.HazelcastRestServices;
import org.apache.seatunnel.engine.server.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerGateway;
import org.apache.seatunnel.engine.server.resourcemanager.HazelcastResourceManagerGateway;
import org.apache.seatunnel.engine.server.rpc.hazelcast.HazelcastWorkerTaskGateway;
import org.apache.seatunnel.engine.server.service.jar.ConnectorArtifactGateway;
import org.apache.seatunnel.engine.server.service.jar.HazelcastConnectorArtifactGateway;

import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.function.Function;
import java.util.function.Supplier;

/** Adapters for the local Hazelcast member behind the 3.1.0 deployment contract. */
public final class HazelcastMemberBindings implements MemberBindings {
    private final NodeEngineImpl nodeEngine;
    private final DeploymentPayloadCodec payloadCodec;
    private final SeaTunnelServer server;

    private HazelcastMemberBindings(SeaTunnelServer server) {
        this.server = server;
        this.nodeEngine = server.getNodeEngine();
        this.payloadCodec = new HazelcastDeploymentPayloadCodec(nodeEngine.getSerializationService());
    }

    @Override
    public DeploymentPayloadCodec payloadCodec() {
        return payloadCodec;
    }

    /** Binds the already-running node supplied by the member launcher. */
    public static final class Factory implements MemberBindings.Factory {
        @Override
        public String identifier() {
            return "hazelcast";
        }

        @Override
        public MemberBindings bind(SeaTunnelServer server) {
            return new HazelcastMemberBindings(server);
        }
    }

    @Override
    public RestServices restServices() {
        return HazelcastRestServices.create(nodeEngine, server);
    }

    @Override
    public JobEventReporter eventReporter() {
        return new HazelcastJobEventReporter(nodeEngine);
    }

    @Override
    public ConnectorArtifactGateway connectorArtifacts() {
        return new HazelcastConnectorArtifactGateway(nodeEngine);
    }

    @Override
    public ResourceManagerGateway resourceManagerGateway() {
        return new HazelcastResourceManagerGateway(nodeEngine);
    }

    @Override
    public WorkerTaskGateway workerTaskGateway(TaskExecutionContext context) {
        return new HazelcastWorkerTaskGateway(context);
    }

    @Override
    public CheckpointTaskGateway checkpointTasks(
            Function<TaskGroupLocation, MemberEndpoint> taskOwners) {
        return new HazelcastCheckpointTaskGateway(nodeEngine, taskOwners);
    }

    @Override
    public EngineStateStores stateStores(
            int metricsPartitionCount, Supplier<CheckpointOverviewStateStore> coordinatorOverview) {
        return new HazelcastEngineStateStores(
                nodeEngine, metricsPartitionCount, coordinatorOverview);
    }
}
