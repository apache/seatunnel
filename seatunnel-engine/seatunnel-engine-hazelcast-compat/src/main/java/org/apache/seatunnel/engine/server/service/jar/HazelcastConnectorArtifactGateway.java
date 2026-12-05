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

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.rpc.ConnectorArtifactGateway;
import org.apache.seatunnel.engine.server.task.operation.DeleteConnectorJarInExecutionNode;
import org.apache.seatunnel.engine.server.task.operation.SendConnectorJarToMemberNodeOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.spi.impl.NodeEngineImpl;

/** Member RPCs that preserve the SeaTunnel 3.1.0 connector archive install and deletion formats. */
public final class HazelcastConnectorArtifactGateway implements ConnectorArtifactGateway {
    private final NodeEngineImpl node;

    /** @param node running member through which requests are sent */
    public HazelcastConnectorArtifactGateway(NodeEngineImpl node) {
        this.node = node;
    }

    @Override
    public void install(
            MemberEndpoint target, ConnectorJar archive, ConnectorJarIdentifier identifier) {
        NodeEngineUtil.sendOperationToMemberNode(
                        node,
                        new SendConnectorJarToMemberNodeOperation(archive, identifier),
                        HazelcastMemberEndpoints.toAddress(target))
                .join();
    }

    @Override
    public void requestDeletion(MemberEndpoint target, ConnectorJarIdentifier identifier) {
        NodeEngineUtil.sendOperationToMemberNode(
                        node,
                        new DeleteConnectorJarInExecutionNode(identifier),
                        HazelcastMemberEndpoints.toAddress(target))
                .join();
    }
}
