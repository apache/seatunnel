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
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.classloader.JobClassLoaderService;
import org.apache.seatunnel.engine.core.job.JobRegistration;
import org.apache.seatunnel.engine.core.parse.InvalidJobDefinitionException;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.serializer.java.JavaDeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointTaskGateway;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.TaskGroupVertex;
import org.apache.seatunnel.engine.server.event.JobEventReporter;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobController;
import org.apache.seatunnel.engine.server.master.JobHistory;
import org.apache.seatunnel.engine.server.metrics.WorkerMetricQueries;
import org.apache.seatunnel.engine.server.observability.RealtimeJobMetrics;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerGateway;
import org.apache.seatunnel.engine.server.resourcemanager.WorkerResourceManager;
import org.apache.seatunnel.engine.server.rest.service.RestServices;
import org.apache.seatunnel.engine.server.rpc.WorkerExecutionGateway;
import org.apache.seatunnel.engine.server.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.service.jar.ConnectorArtifactGateway;
import org.apache.seatunnel.engine.server.service.jar.JobConnectorPackages;
import org.apache.seatunnel.engine.server.service.slot.WorkerSlots;
import org.apache.seatunnel.engine.store.event.EventBufferFactory;

import java.util.ServiceLoader;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Runtime services attached to a single running engine member. The server resolves its configured
 * provider during member initialization and keeps the binding for this incarnation. Task creation
 * and message delivery reuse the binding.
 */
public interface MemberBindings {
    /** Creates the per-member service used to resolve connector packages for submitted jobs. */
    default JobConnectorPackages connectorPackages(EngineMember member) {
        return new JobConnectorPackages(member);
    }

    /**
     * Wraps the encoded submission in the representation accepted by this member's job store. The
     * coordinator persists the returned record before making the job visible to the scheduler.
     *
     * @param timestamp original submission time in epoch milliseconds
     * @param deployment bytes produced by the member's payload codec
     * @return the recoverable record for this submission
     */
    JobRegistration registerDeployment(long timestamp, byte[] deployment);

    /** Creates the job controller that owns one submission on the active coordinator. */
    JobController createJobController(
            long jobId,
            byte[] deployment,
            ExecutorService executor,
            WorkerResourceManager resources,
            JobHistory history,
            EngineStateStores stores,
            EngineConfig config,
            EngineMember member);

    /** Factory for scheduled task groups of this coordinator. */
    TaskGroupVertex.Factory planVertices();

    /** Returns the event buffers bound to this member's cluster. */
    EventBufferFactory eventBuffers();

    /**
     * Releases a terminal task group's execution context on its assigned worker.
     *
     * @param worker endpoint captured in the pipeline cleanup record
     * @param taskGroup task group whose context can be discarded
     * @return completion of the worker's cleanup request; a failed request leaves the task group
     *     pending for the next cleanup pass
     */
    Future<Void> clearTaskGroup(MemberEndpoint worker, TaskGroupLocation taskGroup);

    /** Returns the cluster services bound to this member. */
    ZetaClusterBackend clusterBackend();

    /** Returns a stable per-cluster, per-member namespace for local monitoring storage. */
    String storageIdentity();

    /** Identifies the distributed state store bound to this member. */
    String distributedStoreBackend();

    /** Creates the class-loader service for deployed tasks. */
    default ClassLoaderService classLoaderService(boolean cacheMode) {
        return new JobClassLoaderService(
                cacheMode, () -> clusterBackend().localEndpoint().getHost());
    }

    /** Creates the scheduler's slot service for a worker. The member initializes it once. */
    WorkerSlots slotService(WorkerTaskExecutor worker, SlotServiceConfig config);

    /** Creates the worker execution service before it starts accepting tasks. */
    WorkerTaskExecutor taskExecutionService(EngineMember member);

    /** Creates the coordinator service for a master-capable member. */
    JobDispatcher coordinatorService(EngineMember member);

    /** Creates the metrics service for this term of the active coordinator. */
    RealtimeJobMetrics realtimeMetricsService(JobDispatcher coordinator);

    /** Creates history records with the wire layout selected for this member. */
    JobHistory.Factory jobHistoryFactory();

    /** Binds collection of and decoding of this cluster's worker metrics. */
    WorkerMetricQueries workerMetrics();

    /** Attaches the HTTP endpoints to the services and member transport selected at startup. */
    RestServices restServices();

    /** Returns the transport for reporting job events from this member. */
    JobEventReporter eventReporter();

    /** Returns the transport for distributing and cleaning up connector artifacts. */
    ConnectorArtifactGateway connectorArtifacts();

    /** Returns the cluster transport for the elected coordinator's slot allocator. */
    ResourceManagerGateway resourceManagerGateway();

    /**
     * Creates an uninitialized scheduler for this member and deployment. The coordinator owns its
     * lifecycle.
     */
    WorkerResourceManager createResourceManager(
            EngineConfig config, ResourceManagerDeployment deployment);

    /** Returns the transport for one worker task, owned by its execution context. */
    WorkerTaskGateway workerTaskGateway();

    /** Returns the worker's task execution reporting transport. */
    WorkerExecutionGateway workerExecutionGateway();

    /** Returns a checkpoint transport that resolves each task's current owner before dispatch. */
    CheckpointTaskGateway checkpointTasks(Function<TaskGroupLocation, MemberEndpoint> taskOwners);

    /**
     * Creates the authoritative stores for this member. The optional overview supplier follows the
     * current coordinator term and may return null between terms.
     */
    EngineStateStores stateStores(
            int metricsPartitionCount,
            Supplier<CheckpointOverviewStateStore> coordinatorOverview,
            MetricsSnapshotStateStore coordinatorTaskMetrics);

    /** Maps a planner validation failure to the exception contract exposed by this member. */
    default RuntimeException jobDefinitionFailure(InvalidJobDefinitionException failure) {
        return failure;
    }

    /** Returns the deployment payload codec attached to this member's serialization service. */
    default DeploymentPayloadCodec payloadCodec() {
        return JavaDeploymentPayloadCodec.INSTANCE;
    }

    /** Service-provider entry point used once the member and its local engine are available. */
    interface Factory {
        /** Name accepted by the engine's cluster-backend setting. */
        String identifier();

        /** Attaches to the initialized member without creating another cluster connection. */
        MemberBindings bind(EngineMember server);
    }

    /**
     * Selects exactly one binding factory using the engine class loader.
     *
     * @param identifier configured cluster backend
     * @param server local server whose node has been assigned
     * @return services for this member
     * @throws IllegalArgumentException if the identifier is absent or ambiguous
     */
    static MemberBindings open(String identifier, EngineMember server) {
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
