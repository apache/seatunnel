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

package org.apache.seatunnel.engine.rpc;

import org.apache.seatunnel.engine.cluster.ClusterMembership;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;
import org.apache.seatunnel.engine.server.service.slot.SlotAllocationResult;

/** Member observations and worker calls used by the coordinator's resource manager. */
public interface ResourceManagerGateway extends ClusterMembership {
    /** Reports this member's slot inventory to the coordinator observed at dispatch time. */
    CompletableFuture<Void> heartbeat(WorkerResources worker);

    /**
     * Asks one existing member for its current worker resources.
     *
     * @param endpoint member observed during resource-manager startup
     * @return the remote profile or null for a member without a worker service; communication
     *     failures complete the future exceptionally
     */
    CompletableFuture<WorkerResources> syncWorker(MemberEndpoint endpoint);

    /**
     * Resets a newly registered worker's resource state before accepting its first heartbeat.
     *
     * @param worker profile identifying the reporting worker
     * @return future completed by the worker's response
     */
    CompletableFuture<Void> resetWorker(WorkerResources worker);

    /**
     * Requests a slot on a worker selected by the allocation strategy.
     *
     * @param jobId requesting job
     * @param resource required slot capacity
     * @param worker current profile of the selected worker
     * @return the worker's updated inventory and its selected slot. The slot is null when the
     *     worker has no matching capacity.
     */
    CompletableFuture<SlotAllocationResult> requestSlot(
            long jobId, ResourceProfile resource, WorkerResources worker);

    /**
     * Asks the owning worker to release one slot allocation. A delayed release for an obsolete
     * assignment leaves the current owner in place and returns the worker's current inventory.
     *
     * @param jobId expected owner of the allocation
     * @param slot slot assignment, including allocation sequence and worker identity
     * @return the refreshed worker profile after release, or an exceptional completion on failure
     */
    CompletableFuture<WorkerResources> releaseSlot(long jobId, SlotAllocation slot);
}
