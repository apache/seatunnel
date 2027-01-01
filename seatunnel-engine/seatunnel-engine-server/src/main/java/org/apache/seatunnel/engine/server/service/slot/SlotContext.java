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
    private final Object allocationLock;
    private int closingTasks;
    private Runnable deferredRelease;

    public SlotContext(int slotID, TaskExecutionService taskExecutionService) {
        this(slotID, taskExecutionService, new Object());
    }

    SlotContext(int slotID, TaskExecutionService taskExecutionService, Object allocationLock) {
        this.slotID = slotID;
        this.taskExecutionService = taskExecutionService;
        this.allocationLock = allocationLock;
    }

    /** Serialize entry into close with slot release and master reset. */
    public void beginClose() {
        synchronized (allocationLock) {
            closingTasks++;
        }
    }

    /** The last closing worker honors a release already requested by the master. */
    public void endClose() {
        synchronized (allocationLock) {
            if (--closingTasks == 0 && deferredRelease != null) {
                deferredRelease.run();
                deferredRelease = null;
            }
        }
    }

    // Called by the slot service while holding the allocation lock.
    boolean isClosing() {
        return closingTasks > 0;
    }

    void deferRelease(Runnable release) {
        deferredRelease = release;
    }

    public int getSlotID() {
        return slotID;
    }

    public TaskExecutionService getTaskExecutionService() {
        return taskExecutionService;
    }
}
