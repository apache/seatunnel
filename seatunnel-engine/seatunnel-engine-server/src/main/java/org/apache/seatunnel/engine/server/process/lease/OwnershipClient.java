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

package org.apache.seatunnel.engine.server.process.lease;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OwnershipClaim;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Checks ownership with the elected Master and drops responses from a superseded Master. */
public final class OwnershipClient {
    private final NodeEngineImpl node;
    private final long jobId;
    private final boolean direct;
    private final boolean localMaster;
    private final long leaseMillis;
    private UUID masterId;
    private LeaseBatcher ownershipBatcher;

    public OwnershipClient(
            NodeEngineImpl node,
            long jobId,
            boolean direct,
            boolean localMaster,
            long leaseMillis) {
        this.node = node;
        this.jobId = jobId;
        this.direct = direct;
        this.localMaster = localMaster;
        this.leaseMillis = leaseMillis;
    }

    // A member can retain a stale view of its own slots during a partition. Ask the
    // coordinator via the worker-level batched ownership RPC, never a local slot cache.
    private synchronized LeaseBatcher currentBatcher() {
        Address address = node.getMasterAddress();
        var member = address == null ? null : node.getClusterService().getMember(address);
        if (member == null) {
            masterId = null;
            ownershipBatcher = null;
            throw new IllegalStateException("No elected master for job " + jobId);
        }
        if (!member.getUuid().equals(masterId)) {
            masterId = member.getUuid();
            ownershipBatcher =
                    new LeaseBatcher(
                            claims ->
                                    NodeEngineUtil.sendOperationToMemberNode(
                                            node,
                                            new CheckTaskGroupOwnershipOperation(claims),
                                            address),
                            Math.max(1000L, leaseMillis));
        }
        return ownershipBatcher;
    }

    public Map<OwnershipClaim, Byte> verifyOwned(Set<OwnershipClaim> requested) {
        if (!node.isRunning()) {
            Map<OwnershipClaim, Byte> revoked = new HashMap<>(requested.size());
            for (OwnershipClaim group : requested) {
                revoked.put(group, CheckTaskGroupOwnershipOperation.REVOKED);
            }
            return revoked;
        }
        if (direct && localMaster && node.getThisAddress().equals(node.getMasterAddress())) {
            Map<OwnershipClaim, Byte> owned = new HashMap<>(requested.size());
            for (OwnershipClaim group : requested) {
                owned.put(group, CheckTaskGroupOwnershipOperation.OWNED);
            }
            return owned;
        }
        if (requested.isEmpty()) {
            return Map.of();
        }
        LeaseBatcher batcher = currentBatcher();
        CompletableFuture<Map<OwnershipClaim, Byte>> future = batcher.check(requested);
        try {
            Map<OwnershipClaim, Byte> decisions = future.get(leaseMillis, TimeUnit.MILLISECONDS);
            if (batcher != currentBatcher()) {
                throw new IllegalStateException(
                        "Master changed during ownership check for job " + jobId);
            }
            return decisions;
        } catch (InterruptedException e) {
            future.cancel(false);
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException | TimeoutException e) {
            future.cancel(false);
            throw new IllegalStateException("Cannot verify owner for " + requested, e);
        }
    }

    public boolean owns(OwnershipClaim group) {
        return Byte.valueOf(CheckTaskGroupOwnershipOperation.OWNED)
                .equals(verifyOwned(Set.of(group)).get(group));
    }
}
