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
import org.apache.seatunnel.engine.core.parse.InvalidJobDefinitionException;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.serializer.java.JavaDeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.master.JobController;
import org.apache.seatunnel.engine.server.master.JobHistory;
import org.apache.seatunnel.engine.server.observability.RealtimeJobMetrics;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;
import org.apache.seatunnel.engine.server.resourcemanager.WorkerResourceManager;
import org.apache.seatunnel.engine.server.rest.service.RestServices;
import org.apache.seatunnel.engine.server.rpc.MemberRpcGateways;
import org.apache.seatunnel.engine.server.rpc.MemberRpcServices;
import org.apache.seatunnel.engine.server.service.jar.JobConnectorPackages;
import org.apache.seatunnel.engine.server.service.slot.WorkerSlots;
import org.apache.seatunnel.engine.store.JobRegistration;
import org.apache.seatunnel.engine.store.JobRegistrationSnapshot;
import org.apache.seatunnel.engine.store.event.EventBufferFactory;

import java.util.Collections;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.ExecutorService;

/**
 * Runtime services attached to a single running engine member. The server resolves its configured
 * provider during member initialization and keeps the binding for this incarnation. Task creation
 * and message delivery reuse the binding.
 *
 * <p>The binding supplies the cluster view and storage representation for this member. Outgoing
 * task and checkpoint commands use the gateways installed by {@link EngineMember} after its RPC
 * listener starts. Persisted deployment bytes can therefore use a different codec from traffic sent
 * to a particular worker.
 */
public interface MemberBindings {
    /**
     * Binds the platform's in-band carrier. The runtime calls this only for a cluster whose
     * coordination backend requires the native member channel.
     *
     * @throws UnsupportedOperationException if this platform has no in-band carrier
     */
    default MemberRpcTransport nativeRpcTransport() {
        throw new UnsupportedOperationException("Member platform has no native RPC carrier");
    }

    /**
     * Returns whether an operation targeting the current peer should use the engine's frame
     * protocol. Compatibility platforms resolve the current member incarnation before dispatch. A
     * failed request can already have executed; callers select a route before sending.
     *
     * @param peer logical member endpoint in the current cluster view
     * @return false only when the peer requires the released member protocol
     */
    default boolean supportsMemberFrames(MemberEndpoint peer) {
        return true;
    }

    /** Returns backend-supplied identity tags used in this member's worker metric snapshots. */
    default Map<String, String> localMetricTags() {
        return Collections.emptyMap();
    }

    /**
     * Selects the outgoing native gateways once the frame receiver is installed. A compatibility
     * adapter may choose a legacy operation for a peer that has not advertised frame support.
     */
    default MemberRpcGateways nativeGateways(MemberRpcServices framed) {
        return framed;
    }

    /** Collects this member's local health report for an authenticated diagnostic request. */
    default String localHealthMetrics() {
        throw new UnsupportedOperationException("Local member health reporting is unavailable");
    }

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
    default JobRegistration registerDeployment(long timestamp, byte[] deployment) {
        return new JobRegistrationSnapshot(timestamp, deployment);
    }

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

    /** Returns the event buffers bound to this member's cluster. */
    EventBufferFactory eventBuffers();

    /** Returns the cluster services bound to this member. */
    ZetaClusterBackend clusterBackend();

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
    default JobHistory.Factory jobHistoryFactory(EngineMember member) {
        return JobHistory.factory(
                (jobId, worker) ->
                        member.getRpcServices().observability().removeWorkerLogs(jobId, worker));
    }

    /** Attaches the HTTP endpoints to the services and member transport selected at startup. */
    RestServices restServices();

    /**
     * Creates an uninitialized scheduler for this member and deployment. The coordinator owns its
     * lifecycle.
     */
    WorkerResourceManager createResourceManager(
            EngineConfig config, ResourceManagerDeployment deployment);

    /**
     * Opens the control state supplied by an in-band cluster backend. Standalone storage providers
     * are opened separately during member initialization.
     *
     * @param metricsPartitionCount number of partitions configured for task metrics
     * @return the stores for this member's lifetime
     * @throws UnsupportedOperationException if the platform has no native state store
     */
    default EngineStateStores stateStores(int metricsPartitionCount) {
        throw new UnsupportedOperationException("This cluster has no native state store");
    }

    /** Maps a planner validation failure to the exception contract exposed by this member. */
    default RuntimeException jobDefinitionFailure(InvalidJobDefinitionException failure) {
        return failure;
    }

    /**
     * Returns the codec for reading and writing deployments in this member's job registrations. A
     * task deployment uses the codec selected by its worker placement.
     */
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
