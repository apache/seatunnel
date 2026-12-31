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

package org.apache.seatunnel.resource.process.lease;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.properties.ClusterProperty;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** A single worker shares its master RPC across all job executors. */
public final class WorkerOwnership {
    private final SeaTunnelServer server;
    private final NodeEngine node;
    private final JobProcessOwnershipBatcher batcher;
    private final long haltMillis;
    private final Runnable slowRenewal;

    public WorkerOwnership(SeaTunnelServer server, Runnable slowRenewal) {
        this.server = server;
        this.node = server.getNodeEngine();
        this.slowRenewal = slowRenewal;
        this.haltMillis =
                Math.min(
                        15000L,
                        node.getProperties().getMillis(ClusterProperty.MAX_NO_HEARTBEAT_SECONDS)
                                / 2);
        if (haltMillis <= 0) {
            throw new IllegalArgumentException("A positive worker heartbeat timeout is required");
        }
        this.batcher =
                new JobProcessOwnershipBatcher(
                        this::checkAssignments, JobProcessLease.writeMillis(haltMillis));
    }

    /**
     * Batches renewals from all job JVMs on the worker's existing event loop. Reserve at most one
     * quarter of a normal renewal interval for collecting requests. Idle ticks send no RPC.
     *
     * @param scheduler event loop owned and stopped by the process resource manager
     */
    public void start(ScheduledExecutorService scheduler) {
        long interval = Math.max(1L, JobProcessLease.writeMillis(haltMillis) / 20);
        scheduler.scheduleWithFixedDelay(batcher::flush, interval, interval, TimeUnit.MILLISECONDS);
    }

    /**
     * Takes a fresh master address per batch. A combined member uses the same assignment checker
     * without a network hop. Its state-store reads must not block process exit notifications.
     */
    private CompletionStage<byte[]> checkAssignments(List<OwnershipClaim> claims) {
        Address worker = node.getThisAddress();
        Address master = node.getMasterAddress();
        Member elected = master == null ? null : node.getClusterService().getMember(master);
        if (elected == null) {
            throw new IllegalStateException("No active master to confirm task assignments");
        }
        CompletionStage<byte[]> result;
        if (worker.equals(master)) {
            result =
                    CompletableFuture.supplyAsync(
                            () ->
                                    server.getCoordinatorService()
                                            .checkTaskGroupOwnership(
                                                    worker,
                                                    node.getLocalMember().getUuid(),
                                                    claims));
        } else {
            result =
                    NodeEngineUtil.sendOperationToMemberNode(
                            node, new CheckTaskGroupOwnershipOperation(claims), master);
        }
        return result.thenApply(
                statuses -> {
                    Member current = node.getClusterService().getMember(master);
                    if (!master.equals(node.getMasterAddress())
                            || current == null
                            || !elected.getUuid().equals(current.getUuid())) {
                        throw new IllegalStateException(
                                "Master changed while checking task assignments");
                    }
                    return statuses;
                });
    }

    /** The executor must stop before the cluster may replace an unresponsive worker. */
    public long haltMillis() {
        return haltMillis;
    }

    /** Requires confirmation of this exact grant before handing the deployment to the child. */
    public boolean authorize(OwnershipClaim claim) {
        Byte status = batcher.check(List.of(claim)).join().get(claim);
        return Byte.valueOf(OwnershipStatus.OWNED).equals(status);
    }

    /** Waits for the next worker batch without reusing earlier results across assignments. */
    public Map<OwnershipClaim, Byte> renew(Collection<OwnershipClaim> claims) {
        long start = System.nanoTime();
        try {
            return batcher.enqueue(claims).join();
        } finally {
            if (System.nanoTime() - start
                    >= TimeUnit.MILLISECONDS.toNanos(JobProcessLease.writeMillis(haltMillis) / 2)) {
                slowRenewal.run();
            }
        }
    }
}
