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

package org.apache.seatunnel.engine.cluster.hazelcast;

import org.apache.seatunnel.engine.cluster.ClusterIdGenerator;
import org.apache.seatunnel.engine.cluster.ClusterRegistration;
import org.apache.seatunnel.engine.cluster.CoordinatorElection;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.cluster.metrics.ClusterMetricCollector;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineRetryableException;

import com.hazelcast.cluster.Cluster;
import com.hazelcast.cluster.MembershipEvent;
import com.hazelcast.cluster.MembershipListener;
import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.internal.metrics.DynamicMetricsProvider;
import com.hazelcast.internal.metrics.MetricsRegistry;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

/** A view of an already-running SeaTunnel member. Its lifecycle belongs to the launcher. */
public final class HazelcastClusterBackend extends HazelcastClusterMembership
        implements ZetaClusterBackend {
    /** Configuration and SPI identifier for the Hazelcast cluster backend. */
    public static final String IDENTIFIER = "hazelcast";

    private final NodeEngineImpl nodeEngine;
    private final CoordinatorElection election;
    private final ClusterIdGenerator idGenerator;

    /**
     * Attaches to the engine's member without joining a second cluster.
     *
     * @param nodeEngine the live member supplied by the launcher
     * @param generatorName cluster-wide generator name used by existing SeaTunnel clients
     */
    public HazelcastClusterBackend(NodeEngineImpl nodeEngine, String generatorName) {
        this(nodeEngine, generatorName, null);
    }

    /** Uses the supplied election for engine leadership while keeping Hazelcast member services. */
    public HazelcastClusterBackend(
            NodeEngineImpl nodeEngine, String generatorName, CoordinatorElection election) {
        super(nodeEngine);
        this.election = election;
        this.nodeEngine = Objects.requireNonNull(nodeEngine, "nodeEngine");
        this.idGenerator = idGenerator(nodeEngine.getHazelcastInstance(), generatorName);
    }

    /**
     * Binds a member or client to the same named generator used by SeaTunnel 3.1.0.
     *
     * <p>Allocation is deferred until the first request, since a member may bind its engine
     * services before the cluster has finished starting.
     *
     * @param instance existing member or client; ownership stays with the caller
     * @param generatorName name shared by all participants
     * @return allocator backed by the supplied instance
     */
    public static ClusterIdGenerator idGenerator(HazelcastInstance instance, String generatorName) {
        Objects.requireNonNull(instance, "instance");
        Objects.requireNonNull(generatorName, "generatorName");
        return () -> instance.getFlakeIdGenerator(generatorName).newId();
    }

    @Override
    public RuntimeException coordinatorUnavailable(String message) {
        return new SeaTunnelEngineRetryableException(message);
    }

    @Override
    public ClusterIdGenerator idGenerator() {
        return idGenerator;
    }

    @Override
    public boolean isLocalCoordinator() {
        return election == null
                ? nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress())
                : election.isLocalCoordinator();
    }

    @Override
    public MemberEndpoint coordinatorEndpoint() {
        return election == null ? super.coordinatorEndpoint() : election.coordinatorEndpoint();
    }

    @Override
    public void close() {
        if (election != null) {
            election.close();
        }
    }

    @Override
    public void updateLocalTags(Map<String, String> tags) {
        MemberImpl member = nodeEngine.getLocalMember();
        Map<String, String> previous = MemberRpcCapabilities.slotTags(member.getAttributes());
        member.updateAttribute(MemberRpcCapabilities.replaceTags(member, tags));
        nodeEngine
                .getLogger(HazelcastClusterBackend.class)
                .info(
                        "Node tags updated: node="
                                + member.getAddress()
                                + ", "
                                + previous
                                + " -> "
                                + tags);
    }

    @Override
    public ClusterRegistration onCoordinatorMemberRemoved(Consumer<String> listener) {
        Objects.requireNonNull(listener, "listener");
        Cluster cluster = nodeEngine.getHazelcastInstance().getCluster();
        UUID id =
                cluster.addMembershipListener(
                        new MembershipListener() {
                            @Override
                            public void memberAdded(MembershipEvent event) {}

                            @Override
                            public void memberRemoved(MembershipEvent event) {
                                if (!event.getMember().isLiteMember()) {
                                    listener.accept(event.getMember().getAddress().toString());
                                }
                            }
                        });
        return () -> cluster.removeMembershipListener(id);
    }

    @Override
    public ClusterRegistration registerMetrics(Consumer<ClusterMetricCollector> source) {
        MetricsRegistry registry = nodeEngine.getMetricsRegistry();
        DynamicMetricsProvider provider =
                (descriptor, context) ->
                        source.accept(new HazelcastMetricCollector(descriptor, context));
        registry.registerDynamicMetricsProvider(provider);
        return () -> registry.deregisterDynamicMetricsProvider(provider);
    }
}
