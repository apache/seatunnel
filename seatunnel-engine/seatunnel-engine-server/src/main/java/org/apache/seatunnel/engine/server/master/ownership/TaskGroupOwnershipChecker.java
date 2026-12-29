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

import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.master.JobMaster;

import com.hazelcast.cluster.Address;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Verifies task assignments on the active coordinator, for local workers and remote callers alike.
 * A grant is identified by its task group, worker address and slot sequence.
 */
@Slf4j
public final class TaskGroupOwnershipChecker {
    /** The assignment has been removed or replaced. */
    public static final byte REVOKED = 0;
    /** The caller still owns this exact assignment. */
    public static final byte OWNED = 1;
    /** The caller may retry within its existing deadline, without extending its lease. */
    public static final byte RETRYABLE = 2;

    private final CoordinatorService coordinator;

    public TaskGroupOwnershipChecker(CoordinatorService coordinator) {
        this.coordinator = coordinator;
    }

    /**
     * Resolves each job once and reads one slot snapshot per pipeline. A failed lookup only affects
     * the corresponding job, even when several jobs share a worker request.
     *
     * @param worker member requesting confirmation
     * @param claims assignments in the worker's request order
     * @return one ownership code per claim in the same order
     */
    public byte[] check(Address worker, List<OwnershipClaim> claims) {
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
                        // Restoration can finish between a missing lookup and the following
                        // decision.
                        boolean restoring = coordinator.isJobRestoreInProgress();
                        JobMaster master = coordinator.getJobMaster(jobId);
                        if (master != null) {
                            checkPipelines(master, worker, claims, indices, result);
                        } else if (restoring || coordinator.isJobRestoreInProgress()) {
                            indices.forEach(index -> result[index] = RETRYABLE);
                        }
                    } catch (RuntimeException failure) {
                        indices.forEach(index -> result[index] = RETRYABLE);
                        log.warn("Unable to confirm task assignments for job {}", jobId, failure);
                    }
                });
        return result;
    }

    private void checkPipelines(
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
        Set<OwnershipClaim> owned = new HashSet<>();
        pipelines.forEach(
                (pipeline, groups) ->
                        owned.addAll(master.filterOwnedTaskGroups(pipeline, groups, worker)));
        for (int index : indices) {
            if (owned.contains(claims.get(index))) {
                result[index] = OWNED;
            }
        }
    }
}
