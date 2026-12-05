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
     * Attempts to reserve the requested resources for the job and returns the allocation result
     * with the worker profile.
     */
    SlotAllocationResult requestSlot(long jobID, ResourceProfile resourceProfile);

    /**
     * Resolves a local allocation to the context that hosts its tasks. An unknown slot cannot
     * accept a deployment.
     */
    SlotContext getSlotContext(SlotAllocation slotProfile);

    /** Returns the slot held by the specified job to the worker's available resources. */
    void releaseSlot(long jobId, SlotAllocation slotProfile);

    /** Stops the local slot service and its resource reporting. */
    void close();

    /** Returns the worker's resource profile, including its current slot assignments. */
    WorkerResources getWorkerProfile();
}
