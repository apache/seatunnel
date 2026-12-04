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
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.event.JobEventReporter;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.rest.service.RestServices;
import org.apache.seatunnel.engine.server.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerGateway;
import org.apache.seatunnel.engine.server.service.jar.ConnectorArtifactGateway;

import java.util.ServiceLoader;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Runtime services attached to a single running engine member. The server resolves its configured
 * provider during member initialization and keeps the binding for this incarnation. Task creation
 * and message delivery reuse the binding.
 */
public interface MemberBindings {
    /** Attaches the HTTP endpoints to the services and member transport selected at startup. */
    RestServices restServices();

    /** Returns the transport for reporting job events from this member. */
    JobEventReporter eventReporter();

    /** Returns the transport for distributing and cleaning up connector artifacts. */
    ConnectorArtifactGateway connectorArtifacts();

    /** Returns the cluster transport for the elected coordinator's slot allocator. */
    ResourceManagerGateway resourceManagerGateway();

    /** Returns the transport for one worker task, owned by its execution context. */
    WorkerTaskGateway workerTaskGateway(TaskExecutionContext context);

    /** Returns a checkpoint transport that resolves each task's current owner before dispatch. */
    CheckpointTaskGateway checkpointTasks(Function<TaskGroupLocation, MemberEndpoint> taskOwners);

    /**
     * Creates the authoritative stores for this member. The optional overview supplier follows the
     * current coordinator term and may return null between terms.
     */
    EngineStateStores stateStores(
            int metricsPartitionCount, Supplier<CheckpointOverviewStateStore> coordinatorOverview);

    /** Returns the deployment payload codec attached to this member's serialization service. */
    DeploymentPayloadCodec payloadCodec();

    /** Service-provider entry point used once the member and its local engine are available. */
    interface Factory {
        /** Name accepted by the engine's cluster-backend setting. */
        String identifier();

        /** Attaches to the initialized member without creating another cluster connection. */
        MemberBindings bind(SeaTunnelServer server);
    }

    /**
     * Selects exactly one binding factory using the engine class loader.
     *
     * @param identifier configured cluster backend
     * @param server local server whose node has been assigned
     * @return services for this member
     * @throws IllegalArgumentException if the identifier is absent or ambiguous
     */
    static MemberBindings open(String identifier, SeaTunnelServer server) {
        Factory selected = null;
        for (Factory candidate :
                ServiceLoader.load(Factory.class, MemberBindings.class.getClassLoader())) {
            if (identifier.equals(candidate.identifier())) {
                if (selected != null) {
                    throw new IllegalArgumentException(
                            "Multiple member binding factories registered for " + identifier);
                }
                selected = candidate;
            }
        }
        if (selected == null) {
            throw new IllegalArgumentException(
                    "No member binding factory registered for " + identifier);
        }
        return selected.bind(server);
    }
}
