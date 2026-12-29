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
 * Runtime controls for data-task recovery and access to external sink resources. All task contexts
 * of one executor share the same restore budget and write lease.
 */
public final class TaskExecutionPolicy {

    public static final TaskExecutionPolicy UNRESTRICTED =
            new TaskExecutionPolicy(restored -> true, TaskExecutionLease.UNRESTRICTED);

    private final Predicate<CompletionStage<Void>> restoreAdmission;
    private final BiPredicate<TaskGroupContext, CheckpointBarrier> finalBarrierAdmission;
    private final TaskExecutionLease lease;

    public TaskExecutionPolicy(
            Predicate<CompletionStage<Void>> restoreAdmission, TaskExecutionLease lease) {
        this(restoreAdmission, lease, (group, barrier) -> true);
    }

    /** Process workers validate the final barrier through their parent before preparing writes. */
    public TaskExecutionPolicy(
            Predicate<CompletionStage<Void>> restoreAdmission,
            TaskExecutionLease lease,
            BiPredicate<TaskGroupContext, CheckpointBarrier> finalBarrierAdmission) {
        this.finalBarrierAdmission = Objects.requireNonNull(finalBarrierAdmission);
        this.restoreAdmission = Objects.requireNonNull(restoreAdmission);
        this.lease = Objects.requireNonNull(lease);
    }

    /**
     * Attempts to reserve capacity before the task requests state from the master.
     *
     * @param restored completes after state application, failure or cancellation
     * @return true if the task can leave INIT now
     */
    public boolean tryStartRestore(CompletionStage<Void> restored) {
        return restoreAdmission.test(restored);
    }

    /** Ordinary workers admit barriers locally. An isolated task must still own the execution. */
    public boolean acceptsFinalBarrier(TaskGroupContext group, CheckpointBarrier barrier) {
        return finalBarrierAdmission.test(group, barrier);
    }

    /** Returns the same write guard for the task, its timers and its asynchronous writers. */
    public TaskExecutionLease getLease() {
        return lease;
    }
}
