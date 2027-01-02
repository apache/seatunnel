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

package org.apache.seatunnel.engine.server.execution.policy;

import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;

import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

/**
 * Binds restore admission, final barrier validation and the write lease to one task execution.
 *
 * <p>Tasks can share a restore budget because they compete for the same memory. A write lease has a
 * different lifetime. A timer scheduled by an old execution must keep its original lease even after
 * the task is redeployed at the same location.
 *
 * <p>The worker supplies the decisions when it creates the task context. The policy does not own
 * the shared budget, issue leases or advance a checkpoint.
 */
public final class TaskExecutionPolicy {

    /** Existing in-process tasks need no additional checks beyond the worker's own checks. */
    public static final TaskExecutionPolicy UNRESTRICTED =
            new TaskExecutionPolicy(
                    restored -> true, TaskExecutionLease.UNRESTRICTED, (group, barrier) -> true);

    private final Predicate<CompletionStage<Void>> restoreAdmission;
    private final TaskExecutionLease lease;
    private final BiPredicate<TaskGroupContext, CheckpointBarrier> finalBarrierAdmission;

    /**
     * Requires all three decisions explicitly. Supplying a lease alone cannot establish whether a
     * final barrier still belongs to the active checkpoint.
     *
     * @param restoreAdmission reserves capacity until the supplied restore stage completes
     * @param lease permission to perform external writes for this execution
     * @param finalBarrierAdmission checks the original group and barrier before preparing final
     *     writes
     */
    public TaskExecutionPolicy(
            Predicate<CompletionStage<Void>> restoreAdmission,
            TaskExecutionLease lease,
            BiPredicate<TaskGroupContext, CheckpointBarrier> finalBarrierAdmission) {
        this.restoreAdmission = Objects.requireNonNull(restoreAdmission, "restoreAdmission");
        this.lease = Objects.requireNonNull(lease, "lease");
        this.finalBarrierAdmission =
                Objects.requireNonNull(finalBarrierAdmission, "finalBarrierAdmission");
    }

    /**
     * Checks capacity before requesting state. On admission, the provider must release any reserved
     * capacity exactly once when the stage completes, including failure and cancellation. A refusal
     * leaves no reservation and the task may try again later.
     *
     * @param restored completes when state application finishes, fails or is cancelled
     * @return whether this task can start restoring now
     */
    public boolean tryStartRestore(CompletionStage<Void> restored) {
        return restoreAdmission.test(restored);
    }

    /**
     * Checks a final barrier against the execution that received it. Use the group already resolved
     * for delivery. A second lookup by location could find a replacement execution.
     *
     * @param group original recipient of the barrier
     * @param barrier final checkpoint barrier about to trigger write preparation
     * @return whether the recipient may process this final barrier
     */
    public boolean acceptsFinalBarrier(TaskGroupContext group, CheckpointBarrier barrier) {
        return finalBarrierAdmission.test(group, barrier);
    }

    /**
     * Returns the lease to carry into timers and asynchronous writers. Callers must check
     * permission at the point of each external operation, even if the work was queued while
     * permission was valid.
     *
     * @return the lease bound when this task execution was created
     */
    public TaskExecutionLease getLease() {
        return lease;
    }
}
