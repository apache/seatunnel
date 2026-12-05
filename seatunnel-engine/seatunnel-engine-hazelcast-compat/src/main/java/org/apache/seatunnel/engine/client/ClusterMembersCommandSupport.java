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

package org.apache.seatunnel.engine.client;

import org.apache.seatunnel.engine.cluster.hazelcast.MemberRpcCapabilities;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetCoordinatorMemberCodec;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.impl.clientside.HazelcastClientInstanceImpl;
import com.hazelcast.client.impl.clientside.HazelcastClientProxy;
import com.hazelcast.client.impl.spi.impl.ClientInvocation;
import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import lombok.extern.slf4j.Slf4j;

import java.util.Set;
import java.util.function.Supplier;

/** SeaTunnel 3.1.0 cluster-inspection command exposed by the legacy client transport. */
@Slf4j
public abstract class ClusterMembersCommandSupport {
    private final Supplier<String> requestedClusterName;

    /** @param requestedClusterName supplies the requested name when the command is executed */
    protected ClusterMembersCommandSupport(Supplier<String> requestedClusterName) {
        this.requestedClusterName = requestedClusterName;
    }

    /**
     * Prints the current membership and releases the diagnostic connection before returning.
     *
     * @return snapshot of members exposed by the SeaTunnel 3.1.0 command API
     * @throws SeaTunnelEngineException if the cluster name is missing or inspection fails
     */
    public Set<Member> showClusterMembers() {
        return showClusterMembers(requestedClusterName.get());
    }

    public static Set<Member> showClusterMembers(String clusterName) {
        HazelcastClientInstanceImpl client = null;
        try {
            if (clusterName == null || clusterName.trim().isEmpty()) {
                throw new SeaTunnelEngineException(
                        "Cluster name is required. Please specify it using -cn or --cluster option.");
            }
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            client =
                    ((HazelcastClientProxy) HazelcastClient.newHazelcastClient(clientConfig))
                            .client;
            if (!client.getLifecycleService().isRunning()) {
                throw new SeaTunnelEngineException(
                        String.format(
                                "cluster: %s is not running, Please start the cluster first.",
                                clusterName));
            }
            Set<Member> members = client.getCluster().getMembers();
            if (members.isEmpty()) {
                System.out.println("No active members found in the cluster.");
                return members;
            }

            Member masterMember = client.getClientClusterService().getMasterMember();
            Address coordinator = findCoordinator(client, masterMember, members);
            System.out.printf(
                    "%-36s %-20s %-20s %-10s\n", "Member ID", "Address", "Role", "Version");

            for (Member member : members) {
                System.out.printf(
                        "%-36s %-20s %-20s %-10s\n",
                        member.getUuid(),
                        member.getAddress(),
                        getRole(coordinator, member),
                        member.getVersion());
            }
            return members;
        } catch (Exception e) {
            throw new SeaTunnelEngineException("Failed to get cluster members information", e);
        } finally {
            if (client != null) {
                try {
                    client.shutdown();
                } catch (Exception e) {
                    log.warn("Failed to shutdown Hazelcast client", e);
                }
            }
        }
    }

    /**
     * Resolves the owner through the member protocol without requiring clients to access
     * Kubernetes.
     */
    static Address findCoordinator(
            HazelcastClientInstanceImpl client, Member transportMaster, Set<Member> members)
            throws Exception {
        if (!MemberRpcCapabilities.usesExternalElection(transportMaster)) {
            return transportMaster.getAddress();
        }
        ClientInvocation invocation =
                new ClientInvocation(
                        client,
                        SeaTunnelGetCoordinatorMemberCodec.encodeRequest(),
                        null,
                        transportMaster.getUuid());
        String coordinatorId =
                SeaTunnelGetCoordinatorMemberCodec.decodeResponse(invocation.invoke().get());
        return members.stream()
                .filter(member -> member.getUuid().toString().equals(coordinatorId))
                .map(Member::getAddress)
                .findFirst()
                .orElse(null);
    }

    private static String getRole(Address masterAddress, Member member) {

        if (member.isLiteMember()) {
            return EngineConfig.ClusterRole.WORKER.toString();
        }
        if (member.getAddress().equals(masterAddress)) {
            return "ACTIVE MASTER";
        }
        return EngineConfig.ClusterRole.MASTER.toString();
    }
}
