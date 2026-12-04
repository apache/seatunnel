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

import org.apache.seatunnel.engine.cluster.ClusterMembership;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageMode;
import org.apache.seatunnel.engine.compat.hazelcast.LegacyConnectorUpload;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.RefCount;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;

import java.util.Collection;
import java.util.List;

public class ConnectorPackageService extends LegacyConnectorUpload {
    private final ConnectorJarStorageConfig connectorJarStorageConfig;
    private final ClusterMembership members;
    private final ConnectorArtifactGateway artifacts;
    private final ConnectorJarRefCountStore<ConnectorJarIdentifier, RefCount> referenceCounts;
    private final DeploymentPayloadCodec uploadCodec;
    private final ConnectorJarStorageStrategy connectorJarStorageStrategy;

    public ConnectorPackageService(SeaTunnelServer seaTunnelServer) {
        this.connectorJarStorageConfig =
                seaTunnelServer
                        .getSeaTunnelConfig()
                        .getEngineConfig()
                        .getConnectorJarStorageConfig();
        this.members = seaTunnelServer.getClusterBackend();
        this.artifacts = seaTunnelServer.getMemberBindings().connectorArtifacts();
        this.uploadCodec = seaTunnelServer.getMemberBindings().payloadCodec();
        this.referenceCounts =
                seaTunnelServer.getEngineContext().getStateStores().connectorJarRefCountStore();
        this.connectorJarStorageStrategy =
                StorageStrategyFactory.of(
                        connectorJarStorageConfig.getStorageMode(),
                        connectorJarStorageConfig,
                        seaTunnelServer);
    }

    @Override
    protected DeploymentPayloadCodec legacyUploadCodec() {
        return uploadCodec;
    }

    @Override
    public ConnectorJarIdentifier storeArchive(long jobId, ConnectorJar connectorJar) {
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
        MemberEndpoint local = members.localEndpoint();
        for (MemberEndpoint target : members.memberEndpoints()) {
            if (!target.equals(local)) {
                artifacts.install(target, connectorJar, connectorJarIdentifier);
            }
        }
        return connectorJarIdentifier;
    }

    public void cleanUpWhenJobFinished(
            long jobId, List<ConnectorJarIdentifier> connectorJarIdentifierList) {
        connectorJarStorageStrategy.cleanUpWhenJobFinished(jobId, connectorJarIdentifierList);
    }

    public int getTrackedConnectorJarCount() {
        return referenceCounts.size();
    }

    public long getTotalConnectorJarReferences() {
        Collection<RefCount> refCounts = referenceCounts.values();
        long total = 0L;
        for (RefCount refCount : refCounts) {
            if (refCount != null && refCount.getReferences() != null) {
                total += refCount.getReferences();
            }
        }
        return total;
    }
}
