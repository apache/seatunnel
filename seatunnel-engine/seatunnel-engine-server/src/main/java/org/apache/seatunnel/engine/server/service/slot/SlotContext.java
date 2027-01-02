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

package org.apache.seatunnel.engine.server.service.slot;

import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.ExecutionRef;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.WorkerJobTable;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import com.hazelcast.internal.serialization.Data;

import java.util.concurrent.CompletionStage;

/**
 * Binds a worker slot to one allocation. Deployments retain this exact context through preparation
 * so that releasing and reassigning the same slot ID cannot authorize an earlier request.
 */
public class SlotContext {
    private final TaskExecutionService taskExecutionService;
    private final int slotID;
    private final String sequence;
    private final WorkerJobTable.Slot jobSlot;

    // A slot is assigned to exactly one deployment. Keep its receipt until the allocation ends,
    // even if the task finishes and its checkpoint context has already been discarded.
    private ExecutionRef assignment;
    private CompletionStage<TaskDeployState> receipt;
    private boolean withdrawn;

    /** Retains the original service lookup API without granting a deployment allocation. */
    public SlotContext(int slotID, TaskExecutionService taskExecutionService) {
        this(slotID, taskExecutionService, null, null);
    }

    SlotContext(
            int slotID,
            TaskExecutionService taskExecutionService,
            String sequence,
            WorkerJobTable.Slot jobSlot) {
        this.slotID = slotID;
        this.taskExecutionService = taskExecutionService;
        this.sequence = sequence;
        this.jobSlot = jobSlot;
    }

    public int getSlotID() {
        return slotID;
    }

    public TaskExecutionService getTaskExecutionService() {
        return taskExecutionService;
    }

    /** Returns the allocation token captured when the slot was assigned. */
    public String getSequence() {
        return sequence;
    }

    /**
     * Records the first deployment result for this grant. A retry may arrive after checkpoint
     * cleanup, when the execution registry has already forgotten the group. The caller registers
     * preparation under the same monitor and waits for any previous result outside the monitor.
     *
     * @param target deployment bound to this allocation
     * @param admission result that the first caller completes after preparation
     * @return the original result on replay, or {@code null} for the first caller
     * @throws WrongTargetSlotException if the grant expired, was withdrawn or has another owner
     */
    public synchronized CompletionStage<TaskDeployState> claim(
            ExecutionRef target, CompletionStage<TaskDeployState> admission) {
        ensureValid(target.location().getJobId());
        if (withdrawn
                || !target.allocationSequence().filter(sequence::equals).isPresent()
                || (assignment != null && !assignment.equals(target))) {
            throw new WrongTargetSlotException("Slot " + slotID + " cannot admit " + target);
        }
        if (assignment != null) {
            return receipt;
        }
        assignment = target;
        receipt = admission;
        return null;
    }

    /**
     * Withdraws an unused grant when cancellation overtakes deployment in transit. Once claimed,
     * the execution service owns cancellation of the registered attempt.
     *
     * @param jobId job whose original allocation was resolved by the slot service
     * @throws WrongTargetSlotException if the grant has expired or changed owners
     */
    public synchronized void withdrawIfUnclaimed(long jobId) {
        ensureValid(jobId);
        if (assignment == null) {
            withdrawn = true;
        }
    }

    /**
     * Acquires an independent deployment reference. Returning the slot cannot invalidate
     * classloaders still in use by the deployment.
     *
     * @param jobId job that owns this allocation
     * @return the reference the caller must close on rollback or transfer to the running group
     * @throws WrongTargetSlotException if the slot has been released or reassigned
     */
    public synchronized WorkerJobTable.Deployment beginDeployment(long jobId) {
        ensureValid(jobId);
        return jobSlot.beginDeployment();
    }

    long ownerJobId() {
        return jobSlot.jobId();
    }

    /**
     * @return the original allocation token
     * @deprecated Use {@link #beginDeployment(long)}. Only the slot service owns slot release.
     */
    @Deprecated
    public WorkerJobTable.Slot getJobSlot() {
        return jobSlot;
    }

    /** Deploys a local task group against the allocation selected by the master. */
    public TaskDeployState deployTask(TaskGroupImmutableInformation information) {
        return taskExecutionService.deployTask(information, this);
    }

    /** Deploys a serialized task group against the same allocation as a local deployment. */
    public TaskDeployState deployTask(Data information) {
        return taskExecutionService.deployTask(information, this);
    }

    /**
     * Checks that this allocation still belongs to the deploying job. The execution service holds
     * this monitor across its final check and publication, never during task preparation.
     *
     * @throws WrongTargetSlotException if the allocation is absent, released or owned by another
     *     job
     */
    public synchronized void ensureValid(long jobId) {
        if (jobSlot == null || jobSlot.jobId() != jobId || !jobSlot.isOpen()) {
            throw new WrongTargetSlotException(
                    "Slot " + slotID + " has no active allocation for job " + jobId);
        }
    }

    /** Retires this allocation without revoking resources already held by a running deployment. */
    synchronized void release() {
        jobSlot.close();
    }
}
