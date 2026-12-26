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

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.TaskExecutionService;

import java.util.Objects;

/**
 * Worker-local handle for one slot allocation.
 *
 * <p>Each {@code DefaultSlotService.requestSlot} call creates a distinct {@code SlotContext}
 * carrying the allocation's {@code (ownerJobId, slotID, slotSequence)} identity and a one-way
 * {@code released} fence. Lock ordering is strictly:
 *
 * <ul>
 *   <li>{@code DefaultSlotService -> SlotContext} (only flipping {@code released})
 *   <li>{@code TaskExecutionService -> SlotContext} (only publishing active context maps)
 * </ul>
 *
 * <p>{@code DefaultSlotService} and {@code TaskExecutionService} never acquire each other's
 * monitors, so release and publication cannot deadlock or invert lock order.
 */
public class SlotContext {
    private final TaskExecutionService taskExecutionService;
    private final int slotID;
    private final Long ownerJobId;
    private final String slotSequence;
    private boolean released;

    // This allocation outlives individual task groups. Keep their combined outcome so a
    // release after terminal notification still observes a failed close.
    private CompletableFuture<Void> cleanup = CompletableFuture.completedFuture(null);

    /** Called from runIfActive while publishing a deployment, before release can seal the slot. */
    public synchronized void trackCleanup(CompletableFuture<Void> deploymentCleanup) {
        cleanup = CompletableFuture.allOf(cleanup, deploymentCleanup);
    }

    /** Once markReleased has fenced publication this covers every accepted deployment. */
    synchronized CompletableFuture<Void> cleanupCompletion() {
        return cleanup;
    }

    public SlotContext(int slotID, TaskExecutionService taskExecutionService) {
        this(slotID, null, null, taskExecutionService);
    }

    public SlotContext(
            int slotID,
            Long ownerJobId,
            String slotSequence,
            TaskExecutionService taskExecutionService) {
        this.slotID = slotID;
        this.ownerJobId = ownerJobId;
        this.slotSequence = slotSequence;
        this.taskExecutionService = taskExecutionService;
    }

    public int getSlotID() {
        return slotID;
    }

    public Long getOwnerJobId() {
        return ownerJobId;
    }

    public String getSlotSequence() {
        return slotSequence;
    }

    public TaskExecutionService getTaskExecutionService() {
        return taskExecutionService;
    }

    public synchronized boolean isReleased() {
        return released;
    }

    public synchronized void markReleased() {
        released = true;
    }

    /**
     * Atomically verifies that this allocation has not been released and runs {@code action} while
     * fencing concurrent {@link #markReleased()}.
     *
     * <p>The action must be short and non-blocking, and must not acquire {@code DefaultSlotService}
     * or {@code TaskExecutionService} monitors.
     *
     * @param action publication step to run only if this allocation is still active
     * @return {@code true} if the allocation was active and {@code action} ran; {@code false} if
     *     the allocation had already been released
     */
    public synchronized boolean runIfActive(Runnable action) {
        if (released) {
            return false;
        }
        action.run();
        return true;
    }

    /**
     * Returns whether this context belongs to the given job, slot ID, and allocation sequence.
     * Legacy contexts created without owner/sequence metadata match by slot ID only.
     */
    public boolean matchesAllocation(long jobId, int targetSlotId, String targetSlotSequence) {
        if (slotID != targetSlotId) {
            return false;
        }
        if (ownerJobId == null && slotSequence == null) {
            return true;
        }
        return Objects.equals(ownerJobId, jobId)
                && targetSlotSequence != null
                && Objects.equals(slotSequence, targetSlotSequence);
    }
}
