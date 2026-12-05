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

import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;

/**
 * Owns one worker's resource allocations. The coordinator requests and releases slots by job, and
 * task deployment resolves each allocation to its worker-local context.
 */
public interface WorkerSlots {

    /** Initializes the worker's available slots and starts reporting its resource profile. */
    void init();

    /** Reinitializes the slot service when it is no longer active. */
    void reset();

    /**
     * Reserves resources on this worker for a single job.
     *
     * @param jobID job that owns a successful allocation
     * @param resourceProfile CPU and memory requested by the coordinator
     * @return the updated worker profile and the granted allocation, or a null allocation if no
     *     slot fits. The caller retains the granted sequence for subsequent release.
     */
    SlotAllocationResult requestSlot(long jobID, ResourceProfile resourceProfile);

    /**
     * Resolves the local execution context by slot ID.
     *
     * @param slotProfile allocation supplied with a task deployment
     * @return the worker-owned context that hosts tasks in the slot
     * @throws WrongTargetSlotException if the worker has no context for the ID
     */
    SlotContext getSlotContext(SlotAllocation slotProfile);

    /**
     * Releases the specified assignment. A fixed slot can be granted again to the same job, so
     * implementations check the sequence as well as the owner before freeing resources.
     *
     * @param jobId owning job
     * @param slotProfile original grant including its assignment sequence
     * @throws WrongTargetSlotException if the assignment is absent, stale or belongs to another job
     */
    void releaseSlot(long jobId, SlotAllocation slotProfile);

    /** Stops the local slot service and its resource reporting. */
    void close();

    /** Returns the worker's resource profile, including its current slot assignments. */
    WorkerResources getWorkerProfile();
}
