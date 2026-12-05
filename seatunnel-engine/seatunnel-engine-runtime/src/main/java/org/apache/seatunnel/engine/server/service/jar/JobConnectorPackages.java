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
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.rpc.ConnectorArtifactGateway;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;

import java.util.List;

public class JobConnectorPackages implements AutoCloseable {
    private final ClusterMembership members;
    private final ConnectorArtifactGateway artifacts;
    private final ConnectorJarRefCountStore<ConnectorJarIdentifier> referenceCounts;
    private final ConnectorJarStorageStrategy connectorJarStorageStrategy;

    public JobConnectorPackages(EngineMember seaTunnelServer) {
        ConnectorJarStorageConfig connectorJarStorageConfig =
                seaTunnelServer
                        .getSeaTunnelConfig()
                        .getEngineConfig()
                        .getConnectorJarStorageConfig();
        this.members = seaTunnelServer.getClusterBackend();
        this.artifacts = seaTunnelServer.getMemberGateways().connectorArtifacts();
        this.referenceCounts =
                seaTunnelServer.getEngineContext().getStateStores().connectorJarRefCountStore();
        this.connectorJarStorageStrategy =
                StorageStrategyFactory.of(
                        connectorJarStorageConfig.getStorageMode(),
                        connectorJarStorageConfig,
                        seaTunnelServer);
    }

    public ConnectorJarIdentifier storeArchive(long jobId, ConnectorJar connectorJar) {
        return connectorJarStorageStrategy.storeForJob(
                jobId, connectorJar, id -> installOnWorkers(connectorJar, id));
    }

    private void installOnWorkers(
            ConnectorJar connectorJar, ConnectorJarIdentifier connectorJarIdentifier) {
        MemberEndpoint local = members.localEndpoint();
        for (MemberEndpoint target : members.memberEndpoints()) {
            if (!target.equals(local)) {
                artifacts.install(target, connectorJar, connectorJarIdentifier);
            }
        }
    }

    public void cleanUpWhenJobFinished(
            long jobId, List<ConnectorJarIdentifier> connectorJarIdentifierList) {
        connectorJarStorageStrategy.cleanUpWhenJobFinished(jobId, connectorJarIdentifierList);
    }

    public int getTrackedConnectorJarCount() {
        return referenceCounts.size();
    }

    public long getTotalConnectorJarReferences() {
        return referenceCounts.totalReferences();
    }

    @Override
    public void close() {
        connectorJarStorageStrategy.close();
    }
}
