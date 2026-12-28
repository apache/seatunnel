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

package org.apache.seatunnel.engine.server.service.jar;

import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageMode;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.RefCount;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.runtime.CoordinatorRuntime;
import org.apache.seatunnel.engine.server.runtime.HazelcastCoordinatorRuntime;
import org.apache.seatunnel.engine.server.task.operation.SendConnectorJarToMemberNodeOperation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.SerializationService;
import lombok.extern.slf4j.Slf4j;

import java.util.Collection;
import java.util.List;

/**
 * Stores connector jars on the node that coordinates a job and distributes them to the workers.
 *
 * <p>The service used to be bound to a Hazelcast {@link SeaTunnelServer} because it read the member
 * view and sent operations through the Hazelcast operation service. It now depends on {@link
 * CoordinatorRuntime}, which both control planes provide, so a quorum controller can store and
 * distribute jars over the engine RPC transport without a Hazelcast member.
 */
@Slf4j
public class ConnectorPackageService {

    private static final Logger LOGGER = LoggerFactory.getLogger(ConnectorPackageService.class);

    private final CoordinatorRuntime coordinatorRuntime;

    private final ConnectorJarStorageConfig connectorJarStorageConfig;

    /** Hazelcast codec of the node, or {@code null} when the node has no Hazelcast member. */
    private final SerializationService serializationService;

    private ConnectorJarStorageStrategy connectorJarStorageStrategy;

    /**
     * Creates the service for a node that serves the Hazelcast control plane.
     *
     * @param seaTunnelServer engine server of the member
     */
    public ConnectorPackageService(SeaTunnelServer seaTunnelServer) {
        this(
                seaTunnelServer.getSeaTunnelConfig().getEngineConfig(),
                new HazelcastCoordinatorRuntime(seaTunnelServer.getNodeEngine(), seaTunnelServer),
                seaTunnelServer.getNodeEngine().getSerializationService());
    }

    /**
     * Creates the service for any control plane.
     *
     * @param engineConfig engine configuration of the node
     * @param coordinatorRuntime control plane services of the node
     */
    public ConnectorPackageService(
            EngineConfig engineConfig, CoordinatorRuntime coordinatorRuntime) {
        this(engineConfig, coordinatorRuntime, null);
    }

    private ConnectorPackageService(
            EngineConfig engineConfig,
            CoordinatorRuntime coordinatorRuntime,
            SerializationService serializationService) {
        this.coordinatorRuntime = coordinatorRuntime;
        this.serializationService = serializationService;
        this.connectorJarStorageConfig = engineConfig.getConnectorJarStorageConfig();
        this.connectorJarStorageStrategy =
                StorageStrategyFactory.of(
                        connectorJarStorageConfig.getStorageMode(),
                        connectorJarStorageConfig,
                        coordinatorRuntime);
    }

    /**
     * Stores one connector jar and sends it to every other member.
     *
     * @param jobId job the jar belongs to
     * @param connectorJarData Hazelcast-serialized jar; only a Hazelcast node accepts this form
     * @return the identity the jar is stored under
     */
    public ConnectorJarIdentifier storageConnectorJarFile(long jobId, Data connectorJarData) {
        if (serializationService == null) {
            throw new ClusterUnavailableException(
                    "This node has no Hazelcast serialization service; upload the jar over the "
                            + "engine control-plane protocol instead");
        }
        return storageConnectorJarFile(
                jobId, serializationService.<ConnectorJar>toObject(connectorJarData));
    }

    /**
     * Stores one connector jar and sends it to every other member.
     *
     * <p>The local copy is written first and the workers that are currently members receive the
     * same bytes and identity, so a task deployed to any of them finds the jar at the path the
     * identifier names. When the jar is already stored, the reference count of a shared store is
     * increased and the file is not transferred again.
     *
     * @param jobId job the jar belongs to
     * @param connectorJar jar package
     * @return the identity the jar is stored under
     */
    public ConnectorJarIdentifier storageConnectorJarFile(long jobId, ConnectorJar connectorJar) {
        /*
         * If the server holds the same Jar package file, there is no need for additional storage.
         * When the Connector Jar storage strategy is SharedConnectorJarStorageStrategy, the
         * reference count in the connectorJarRefCounters needs to be increased. When the Connector
         * Jar storage strategy is IsolatedConnectorJarStorageStrategy, we don't need to do any
         * processing, just return the identifier of connector jar.
         */
        boolean connectorJarExisted =
                connectorJarStorageStrategy.checkConnectorJarExisted(jobId, connectorJar);
        if (connectorJarExisted) {
            ConnectorJarIdentifier connectorJarIdentifier =
                    connectorJarStorageStrategy.getConnectorJarIdentifier(jobId, connectorJar);
            ConnectorJarStorageMode storageMode = connectorJarStorageConfig.getStorageMode();
            if (storageMode.equals(ConnectorJarStorageMode.SHARED)) {
                SharedConnectorJarStorageStrategy sharedConnectorJarStorageStrategy =
                        (SharedConnectorJarStorageStrategy) connectorJarStorageStrategy;
                sharedConnectorJarStorageStrategy.increaseRefCountForConnectorJar(
                        connectorJarIdentifier);
            }
            return connectorJarStorageStrategy.getConnectorJarIdentifier(jobId, connectorJar);
        }
        ConnectorJarIdentifier connectorJarIdentifier =
                connectorJarStorageStrategy.storageConnectorJarFile(jobId, connectorJar);
        Address localAddress = coordinatorRuntime.localAddress();
        for (Address address : coordinatorRuntime.members()) {
            if (!address.equals(localAddress)) {
                sendConnectorJarToMemberNode(connectorJarIdentifier, connectorJar, address);
            }
        }
        return connectorJarIdentifier;
    }

    private void sendConnectorJarToMemberNode(
            ConnectorJarIdentifier connectorJarIdentifier,
            ConnectorJar connectorJar,
            Address address) {
        coordinatorRuntime
                .callWorker(
                        address,
                        new SendConnectorJarToMemberNodeOperation(
                                connectorJar, connectorJarIdentifier))
                .join();
    }

    public void cleanUpWhenJobFinished(
            long jobId, List<ConnectorJarIdentifier> connectorJarIdentifierList) {
        connectorJarStorageStrategy.cleanUpWhenJobFinished(jobId, connectorJarIdentifierList);
    }

    public int getTrackedConnectorJarCount() {
        return coordinatorRuntime.stateStores().connectorJarRefCountStore().size();
    }

    public long getTotalConnectorJarReferences() {
        Collection<RefCount> refCounts =
                coordinatorRuntime.stateStores().connectorJarRefCountStore().values();
        long total = 0L;
        for (RefCount refCount : refCounts) {
            if (refCount != null && refCount.getReferences() != null) {
                total += refCount.getReferences();
            }
        }
        return total;
    }
}
