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

public class SlotContext {
    private final TaskExecutionService taskExecutionService;
    private final int slotID;
    private final Long ownerJobId;
    private boolean released;

    public SlotContext(int slotID, TaskExecutionService taskExecutionService) {
        this(slotID, taskExecutionService, null);
    }

    SlotContext(int slotID, TaskExecutionService taskExecutionService, Long ownerJobId) {
        this.slotID = slotID;
        this.taskExecutionService = taskExecutionService;
        this.ownerJobId = ownerJobId;
    }

    public int getSlotID() {
        return slotID;
    }

    public TaskExecutionService getTaskExecutionService() {
        return taskExecutionService;
    }

    synchronized void release() {
        released = true;
    }

    public synchronized void checkActive(long jobId) {
        if (released || (ownerJobId != null && ownerJobId != jobId)) {
            throw new WrongTargetSlotException(
                    "Slot " + slotID + " has no active allocation for job " + jobId);
        }
    }

    /** Serialize only the publication of a prepared task group with release of this allocation. */
    public synchronized void publishTaskGroup(long jobId, Runnable publish) {
        checkActive(jobId);
        publish.run();
    }
}
