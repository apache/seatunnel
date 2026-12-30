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

import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.execution.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

public interface SlotService {

    void init();

    void reset();

    SlotAndWorkerProfile requestSlot(long jobID, ResourceProfile resourceProfile);

    /** Process workers use a stable request ID to replay an allocation after a lost response. */
    default SlotAndWorkerProfile requestSlot(
            long jobID, ResourceProfile resourceProfile, String requestId) {
        return requestSlot(jobID, resourceProfile);
    }

    default SlotAndWorkerProfile requestSlot(
            long jobID, ResourceProfile resourceProfile, String requestId, JobRunIdentity run) {
        return requestSlot(jobID, resourceProfile, requestId);
    }

    /**
     * The extra heap request belongs to the job. It does not change the per-slot resource profile.
     */
    default SlotAndWorkerProfile requestSlot(
            long jobID,
            ResourceProfile resourceProfile,
            String requestId,
            JobRunIdentity run,
            Integer requestedHeapMb) {
        return requestSlot(jobID, resourceProfile, requestId, run);
    }

    /** Records receipt of an exact live process grant before the coordinator can use it. */
    default boolean confirmSlot(SlotProfile slotProfile) {
        return false;
    }

    SlotContext getSlotContext(SlotProfile slotProfile);

    /** Return the original local assignment or null after it has been released. */
    default SlotAllocation allocation(String sequence) {
        for (SlotProfile slot : getWorkerProfile().getAssignedSlots()) {
            if (sequence.equals(slot.getSequence())) {
                return getSlotContext(slot).allocation();
            }
        }
        return null;
    }

    /** Returns whether the worker still owns the allocation identified by this sequence. */
    default boolean isSlotAssigned(String sequence) {
        for (SlotProfile slot : getWorkerProfile().getAssignedSlots()) {
            if (sequence.equals(slot.getSequence())) {
                return true;
            }
        }
        return false;
    }

    void releaseSlot(long jobId, SlotProfile slotProfile);

    void close();

    WorkerProfile getWorkerProfile();
}
