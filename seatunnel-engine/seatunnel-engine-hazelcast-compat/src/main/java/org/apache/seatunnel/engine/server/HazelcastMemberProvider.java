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

import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastClusterBackend;
import org.apache.seatunnel.engine.common.config.MemberConfiguration;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;

import com.hazelcast.instance.impl.HazelcastInstanceImpl;

/** Starts the member and extension used by the 3.1 transport. */
public final class HazelcastMemberProvider implements MemberProvider {
    @Override
    public String identifier() {
        return HazelcastClusterBackend.IDENTIFIER;
    }

    @Override
    public RunningSeaTunnelServer start(
            MemberConfiguration configuration,
            String instanceName,
            ResourceManagerDeployment resourceManagerFactory) {
        if (!(configuration instanceof SeaTunnelConfig)) {
            throw new IllegalArgumentException(
                    "The hazelcast member provider requires SeaTunnelConfig");
        }
        HazelcastInstanceImpl member =
                SeaTunnelServerStarter.createHazelcastInstance(
                        (SeaTunnelConfig) configuration,
                        instanceName,
                        ResourceManagerFactory.forDeployment(resourceManagerFactory));
        try {
            SeaTunnelServer server =
                    member.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            return new RunningSeaTunnelServer(server, member::shutdown);
        } catch (RuntimeException | Error failure) {
            try {
                member.shutdown();
            } catch (RuntimeException | Error duringShutdown) {
                failure.addSuppressed(duringShutdown);
            }
            throw failure;
        }
    }
}
