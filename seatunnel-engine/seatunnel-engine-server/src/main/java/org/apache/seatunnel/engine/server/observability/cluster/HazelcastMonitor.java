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

package org.apache.seatunnel.engine.server.observability.cluster;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.observability.cluster.ClusterObservabilityService.ClusterObservabilitySnapshot;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.EngineStateStoreMetricExports;

import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.internal.util.executor.ManagedExecutorService;
import com.hazelcast.partition.PartitionService;
import com.hazelcast.spi.impl.executionservice.ExecutionService;
import io.prometheus.client.Collector.MetricFamilySamples;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public final class HazelcastMonitor {
    private long started;
    private Address sampledMaster;
    private int membershipVersion;
    private CompletableFuture<String> sample;

    // Coalesce requests even when browsers use different HTTP members. Never wait for a
    // partition safety probe on a Hazelcast operation thread or the membership event thread.
    public synchronized CompletableFuture<String> sample(Node node, SeaTunnelServer server) {
        long now = System.nanoTime();
        Address master = node.getMasterAddress();
        int version = node.getClusterService().getMemberListVersion();
        boolean changed = !Objects.equals(master, sampledMaster) || version != membershipVersion;
        if (sample == null
                || (sample.isDone()
                        && (changed || now - started >= TimeUnit.SECONDS.toNanos(30)))) {
            sample =
                    CompletableFuture.supplyAsync(
                            () -> collect(node, server).toString(),
                            node.nodeEngine
                                    .getExecutionService()
                                    .getExecutor(ExecutionService.ASYNC_EXECUTOR));
            started = now;
            sampledMaster = master;
            membershipVersion = version;
        }
        return sample;
    }

    private JsonObject collect(Node node, SeaTunnelServer server) {
        Address master = node.getMasterAddress();
        PartitionService partitions = node.hazelcastInstance.getPartitionService();
        JsonObject result =
                new JsonObject()
                        .add("uuid", node.getLocalMember().getUuid().toString())
                        .add("sampledAt", node.getClusterService().getClusterTime())
                        .add("memberCount", node.getClusterService().getMembers().size())
                        .add("partitionCount", node.getPartitionService().getPartitionCount())
                        .add("localSafe", partitions.isLocalMemberSafe())
                        .add("executors", executors(node.nodeEngine.getExecutionService()))
                        .add("stores", stores(new EngineStateStoreMetricExports(node).collect()));
        if (master != null) {
            result.add("master", address(master));
        }
        if (node.getThisAddress().equals(master)) {
            ClusterObservabilitySnapshot events =
                    server.getClusterObservabilityService().snapshot();
            result.add("masterChanges", events.getMasterChangeTotal())
                    .add("lastMasterChange", events.getLastMasterChangeTimestampMs())
                    .add("joins", events.getMemberJoinTotal())
                    .add("lastJoin", events.getLastMemberJoinTimestampMs())
                    .add("leaves", events.getMemberLeaveTotal())
                    .add("lastLeave", events.getLastMemberLeaveTimestampMs())
                    .add("migrating", node.getPartitionService().hasOnGoingMigration());
            if (server.getSeaTunnelConfig().getEngineConfig().getClusterRole()
                    != EngineConfig.ClusterRole.WORKER) {
                result.add("coordinatorActive", server.isCoordinatorActive());
            }
            // isClusterSafe() itself calls every member. Only the master should probe it.
            result.add("clusterSafe", partitions.isClusterSafe());
        }
        if (!Objects.equals(master, node.getMasterAddress())) {
            throw new IllegalStateException("Master changed during sampling");
        }
        return result;
    }

    public static String address(Address address) {
        String host = address.getHost();
        return (host.contains(":") ? "[" + host + "]" : host) + ":" + address.getPort();
    }

    static JsonObject stores(List<MetricFamilySamples> families) {
        JsonObject stores = new JsonObject();
        for (MetricFamilySamples family : families) {
            for (MetricFamilySamples.Sample metric : family.samples) {
                String name = metric.labelValues.get(metric.labelNames.indexOf("store"));
                if (stores.get(name) == null) {
                    stores.add(name, new JsonObject());
                }
                stores.get(name).asObject().add(metric.name, (long) metric.value);
            }
        }
        return stores;
    }

    // Read the same managed executors as NodeMetricExports without requiring JMX.
    static JsonObject executors(ExecutionService service) {
        return new JsonObject()
                .add("system", executor(service.getExecutor(ExecutionService.SYSTEM_EXECUTOR)))
                .add("async", executor(service.getExecutor(ExecutionService.ASYNC_EXECUTOR)))
                .add(
                        "scheduled",
                        executor(service.getExecutor(ExecutionService.SCHEDULED_EXECUTOR)))
                .add("client", executor(service.getExecutor(ExecutionService.CLIENT_EXECUTOR)))
                .add(
                        "clientQuery",
                        executor(service.getExecutor(ExecutionService.CLIENT_QUERY_EXECUTOR)))
                .add(
                        "clientBlocking",
                        executor(service.getExecutor(ExecutionService.CLIENT_BLOCKING_EXECUTOR)))
                .add("io", executor(service.getExecutor(ExecutionService.IO_EXECUTOR)))
                .add(
                        "offloadable",
                        executor(service.getExecutor(ExecutionService.OFFLOADABLE_EXECUTOR)));
    }

    private static JsonObject executor(ManagedExecutorService pool) {
        return new JsonObject()
                .add("queue", pool.getQueueSize())
                .add("remaining", pool.getRemainingQueueCapacity())
                .add("pool", pool.getPoolSize())
                .add("max", pool.getMaximumPoolSize())
                .add("executed", pool.getCompletedTaskCount())
                .add("shutdown", pool.isShutdown())
                .add("terminated", pool.isTerminated());
    }
}
