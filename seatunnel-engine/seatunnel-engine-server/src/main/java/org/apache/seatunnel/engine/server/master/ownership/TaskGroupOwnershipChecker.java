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
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import com.hazelcast.cluster.Address;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/**
 * Verifies task assignments on the active coordinator, for local workers and remote callers alike.
 * Checks each assignment against its worker incarnation, deployment and execution phase.
 */
@Slf4j
public final class TaskGroupOwnershipChecker {

    private TaskGroupOwnershipChecker() {}

    /**
     * Resolves each job once and reads one slot snapshot per pipeline. A failed lookup only affects
     * the corresponding job, even when several jobs share a worker request.
     *
     * @param worker member requesting confirmation
     * @param member member UUID from the invocation
     * @param claims assignments in the worker's request order
     * @param jobMasterProvider resolves the pending or running master of a job
     * @param restoreInProgress reports whether a missing job may still be restored
     * @return one {@link OwnershipStatus} code per claim in the same order
     */
    public static byte[] check(
            Address worker,
            UUID member,
            List<OwnershipClaim> claims,
            Function<Long, JobMaster> jobMasterProvider,
            BooleanSupplier restoreInProgress) {
        byte[] result = new byte[claims.size()];
        if (worker == null || member == null) {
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
                            checkPipelines(master, worker, member, claims, indices, result);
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
            UUID member,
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
                        decisions.putAll(
                                master.checkTaskGroupOwnership(pipeline, groups, worker, member)));
        for (int index : indices) {
            result[index] = decisions.getOrDefault(claims.get(index), OwnershipStatus.REVOKED);
        }
    }

    /** An active deployment and its retained checkpoint context have distinct permissions. */
    public static Map<OwnershipClaim, Byte> checkPipeline(
            Map<TaskGroupLocation, SlotProfile> slots,
            Map<TaskGroupLocation, PhysicalVertex> vertices,
            Collection<OwnershipClaim> claims,
            Address worker,
            UUID member) {
        Map<OwnershipClaim, Byte> decisions = new HashMap<>();
        for (OwnershipClaim claim : claims) {
            SlotProfile slot = slots.get(claim.getLocation());
            PhysicalVertex vertex = vertices.get(claim.getLocation());
            if (slot == null
                    || vertex == null
                    || !worker.equals(slot.getWorker())
                    || claim.getSequence() == null
                    || !claim.getSequence().equals(slot.getSequence())
                    || !slot.matchesMember(member)) {
                continue;
            }
            ExecutionState state = vertex.getExecutionState();
            Long execution = vertex.currentDeploymentId();
            if (execution == null || execution != claim.getExecutionId()) {
                continue;
            }
            if (state == ExecutionState.DEPLOYING || state == ExecutionState.RUNNING) {
                // The worker may finish before its terminal report reaches this master.
                decisions.put(
                        claim,
                        claim.isRetained() ? OwnershipStatus.RETRYABLE : OwnershipStatus.OWNED);
            } else if (state == ExecutionState.CANCELING || state == ExecutionState.FAILING) {
                // Allow cooperative close to finish within the existing deadline. Do not
                // extend the write window or terminate the JVM while close is in progress.
                decisions.put(claim, OwnershipStatus.RETRYABLE);
            } else if (state == ExecutionState.FINISHED && claim.isRetained()) {
                decisions.put(claim, OwnershipStatus.OWNED);
            }
        }
        return decisions;
    }
}
