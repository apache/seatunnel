/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.server.rest.service.hazelcast;

import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.diagnostic.PendingJobsResponse;
import org.apache.seatunnel.engine.server.diagnostic.WorkerResourceSnapshot;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.GetOverviewOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.GetPendingJobsOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.GetWorkerResourcesOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.OverviewInfo;
import org.apache.seatunnel.engine.server.rest.service.PendingJobsQuery;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.core.MemberLeftException;
import com.hazelcast.spi.exception.TargetDisconnectedException;
import com.hazelcast.spi.exception.TargetNotMemberException;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Collections;
import java.util.Map;
import java.util.function.Function;

/** Reads scheduler resources locally on the coordinator or uses the legacy member protocol. */
public class HazelcastResourceQueries implements PendingJobsQuery {

    private final NodeEngineImpl nodeEngine;

    public HazelcastResourceQueries(NodeEngineImpl nodeEngine) {
        this.nodeEngine = nodeEngine;
    }

    protected SeaTunnelServer getSeaTunnelServer(boolean coordinatorOnly) {
        return HazelcastRestServices.findServer(nodeEngine, coordinatorOnly);
    }

    @Override
    public PendingJobsResponse getPendingJobs(Map<String, String> tags, Long jobId, int limit) {
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(true);
        if (seaTunnelServer == null) {
            return (PendingJobsResponse)
                    NodeEngineUtil.sendOperationToMasterNode(
                                    nodeEngine, new GetPendingJobsOperation(tags, jobId, limit))
                            .join();
        }
        return seaTunnelServer.getCoordinatorService().getPendingJobs(tags, jobId, limit);
    }

    public OverviewInfo getOverviewInfo(Map<String, String> tags) {
        OverviewInfo overviewInfo;

        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(true);

        if (seaTunnelServer == null) {
            // Master election may not be finished yet (e.g. right after local engine startup).
            // Avoid sending operation to a null master address which will trigger NPE.
            Address coordinator = NodeEngineUtil.coordinatorAddress(nodeEngine);
            if (coordinator == null) {
                overviewInfo = new OverviewInfo();
            } else {
                overviewInfo =
                        (OverviewInfo)
                                NodeEngineUtil.sendOperationToMemberNode(
                                                nodeEngine,
                                                new GetOverviewOperation(tags),
                                                coordinator)
                                        .join();
            }
        } else {
            overviewInfo = GetOverviewOperation.getOverviewInfo(seaTunnelServer, nodeEngine, tags);
        }

        return overviewInfo;
    }

    /** Returns the local master's snapshot or forwards the request to the current master. */
    public WorkerResourceSnapshot getWorkerResources() {
        return workerResources(getSeaTunnelServer(true), nodeEngine, this::invokeOnMaster);
    }

    /**
     * Reads the local coordinator's inventory, or resolves a remote coordinator for this attempt.
     */
    public static WorkerResourceSnapshot workerResources(
            SeaTunnelServer local,
            NodeEngineImpl nodeEngine,
            Function<Address, WorkerResourceSnapshot> remote) {
        if (local != null) {
            return GetWorkerResourcesOperation.getWorkerResourceSnapshot(local);
        }
        Address masterAddress = NodeEngineUtil.coordinatorAddress(nodeEngine);
        if (masterAddress == null) {
            return unavailableSnapshot();
        }
        try {
            return remote.apply(masterAddress);
        } catch (RuntimeException e) {
            if (isTransientMasterFailure(e)) {
                return unavailableSnapshot();
            }
            throw e;
        }
    }

    protected WorkerResourceSnapshot invokeOnMaster(Address masterAddress) {
        return invokeReleased(nodeEngine, masterAddress);
    }

    /** Sends the released inventory operation to one member identified before dispatch. */
    public static WorkerResourceSnapshot invokeReleased(
            NodeEngineImpl nodeEngine, Address masterAddress) {
        return (WorkerResourceSnapshot)
                NodeEngineUtil.sendOperationToMemberNode(
                                nodeEngine, new GetWorkerResourcesOperation(), masterAddress)
                        .join();
    }

    private static WorkerResourceSnapshot unavailableSnapshot() {
        return new WorkerResourceSnapshot(
                false, System.currentTimeMillis(), Collections.emptyList());
    }

    /** Identifies failures caused by a master transition while the request is in flight. */
    private static boolean isTransientMasterFailure(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof TargetNotMemberException
                    || current instanceof TargetDisconnectedException
                    || current instanceof MemberLeftException
                    || current instanceof HazelcastInstanceNotActiveException
                    || current instanceof SeaTunnelEngineException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
