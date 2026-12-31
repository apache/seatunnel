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

package org.apache.seatunnel.engine.server.master.ownership;

import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import com.hazelcast.cluster.Address;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/**
 * Verifies task assignments on the active coordinator, for local workers and remote callers alike.
 * Each check covers the grant, the execution occupying it and the requested permission.
 */
@Slf4j
public final class TaskGroupOwnershipChecker {

    private TaskGroupOwnershipChecker() {}

    /**
     * Resolves each job once and reads one slot snapshot per pipeline. A failed lookup only affects
     * the corresponding job, even when several jobs share a worker request.
     *
     * @param worker member requesting confirmation
     * @param claims assignments in the worker's request order
     * @param jobMasterProvider resolves the pending or running master of a job
     * @param restoreInProgress reports whether a missing job may still be restored
     * @return one {@link OwnershipStatus} code per claim in the same order
     */
    public static byte[] check(
            Address worker,
            List<OwnershipClaim> claims,
            Function<Long, JobMaster> jobMasterProvider,
            BooleanSupplier restoreInProgress) {
        byte[] result = new byte[claims.size()];
        if (worker == null) {
            return result;
        }
        Map<Long, List<Integer>> byJob = new HashMap<>();
        for (int index = 0; index < claims.size(); index++) {
            long jobId = claims.get(index).getLocation().getJobId();
            byJob.computeIfAbsent(jobId, ignored -> new ArrayList<>()).add(index);
        }
        byJob.forEach(
                (jobId, indices) -> {
                    try {
                        // Recovery can start or finish while the lookup is in flight.
                        boolean restoring = restoreInProgress.getAsBoolean();
                        JobMaster master = jobMasterProvider.apply(jobId);
                        if (master != null) {
                            checkPipelines(master, worker, claims, indices, result);
                        } else if (restoring || restoreInProgress.getAsBoolean()) {
                            indices.forEach(index -> result[index] = OwnershipStatus.RETRYABLE);
                        }
                    } catch (RuntimeException failure) {
                        indices.forEach(index -> result[index] = OwnershipStatus.RETRYABLE);
                        log.warn("Unable to confirm task assignments for job {}", jobId, failure);
                    }
                });
        return result;
    }

    private static void checkPipelines(
            JobMaster master,
            Address worker,
            List<OwnershipClaim> claims,
            List<Integer> indices,
            byte[] result) {
        Map<Integer, List<OwnershipClaim>> pipelines = new HashMap<>();
        for (int index : indices) {
            OwnershipClaim claim = claims.get(index);
            int pipeline = claim.getLocation().getPipelineId();
            pipelines.computeIfAbsent(pipeline, ignored -> new ArrayList<>()).add(claim);
        }
        Map<OwnershipClaim, Byte> decisions = new HashMap<>();
        pipelines.forEach(
                (pipeline, groups) ->
                        decisions.putAll(master.checkTaskGroupOwnership(pipeline, groups, worker)));
        for (int index : indices) {
            result[index] = decisions.getOrDefault(claims.get(index), OwnershipStatus.REVOKED);
        }
    }

    /**
     * Read the published execution without taking the vertex monitor. A vertex can be holding that
     * monitor while waiting for this very deployment to be authorized by the worker.
     */
    public static byte checkAssignment(
            OwnershipClaim claim, Address worker, SlotProfile slot, PhysicalVertex vertex) {
        if (slot == null
                || vertex == null
                || !worker.equals(slot.getWorker())
                || claim.getSequence() == null
                || !claim.getSequence().equals(slot.getSequence())) {
            return OwnershipStatus.REVOKED;
        }
        Long execution = vertex.currentDeploymentId();
        if (execution == null || execution != claim.getExecutionId()) {
            return OwnershipStatus.REVOKED;
        }
        ExecutionState state = vertex.getExecutionState();
        if (!execution.equals(vertex.currentDeploymentId())) {
            return OwnershipStatus.REVOKED;
        }
        if (state == ExecutionState.DEPLOYING || state == ExecutionState.RUNNING) {
            // A fast group may have finished locally before its report reaches the master.
            return claim.isRetained() ? OwnershipStatus.RETRYABLE : OwnershipStatus.OWNED;
        }
        if (state == ExecutionState.CANCELING || state == ExecutionState.FAILING) {
            return OwnershipStatus.RETRYABLE;
        }
        return state == ExecutionState.FINISHED && claim.isRetained()
                ? OwnershipStatus.OWNED
                : OwnershipStatus.REVOKED;
    }
}
