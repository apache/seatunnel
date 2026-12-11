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
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import java.util.Set;

public interface SlotService {

    void init();

    /**
     * Reconciles the worker's slot table with the master's ownership view at a reset boundary.
     *
     * <p>An assignment is kept when its allocation identity (worker, slot id, sequence) is still
     * recorded by the master for a live job, or when a running local task group still backs it.
     * Everything else is reclaimed. Matching by identity, not by job id, is what returns grants
     * that only ever lived in the old master's memory to the pool. The service itself is never torn
     * down, so slot and sequence identities stay stable for the restored master.
     *
     * @param liveAssignments assignments the master still records as owned for live jobs, or {@code
     *     null} when the master provided no view (keep every assignment)
     */
    void reset(Set<SlotProfile> liveAssignments);

    /**
     * Resets without a live-job view.
     *
     * <p>Kept as the compatibility entry point for masters that do not send a view; it is
     * equivalent to {@code reset(null)} and therefore keeps every assignment.
     */
    void reset();

    SlotAndWorkerProfile requestSlot(long jobID, ResourceProfile resourceProfile);

    SlotContext getSlotContext(SlotProfile slotProfile);

    void releaseSlot(long jobId, SlotProfile slotProfile);

    void close();

    WorkerProfile getWorkerProfile();
}
