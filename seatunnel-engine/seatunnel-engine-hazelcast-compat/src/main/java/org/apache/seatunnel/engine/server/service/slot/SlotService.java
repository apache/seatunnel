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
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

/**
 * Worker slot operations exposed to 3.1 callers. The released profile types preserve the ownership
 * and allocation identity sent in member messages.
 */
public interface SlotService extends WorkerSlots {

    /** {@inheritDoc} */
    void init();

    /** {@inheritDoc} */
    void reset();

    /**
     * Reserves resources for the job and reports the allocation and worker profile in their
     * released representation.
     */
    SlotAndWorkerProfile requestSlot(long jobID, ResourceProfile resourceProfile);

    /** Resolves the released slot profile to the worker-local execution context. */
    SlotContext getSlotContext(SlotProfile slotProfile);

    /** Releases a job-owned slot described by a released profile. */
    void releaseSlot(long jobId, SlotProfile slotProfile);

    /** {@inheritDoc} */
    @Override
    default SlotContext getSlotContext(SlotAllocation allocation) {
        return getSlotContext(SlotProfile.forWire(allocation));
    }

    /** {@inheritDoc} */
    @Override
    default void releaseSlot(long jobId, SlotAllocation allocation) {
        releaseSlot(jobId, SlotProfile.forWire(allocation));
    }

    /** {@inheritDoc} */
    void close();

    /** Returns the current worker profile in its released representation. */
    WorkerProfile getWorkerProfile();
}
