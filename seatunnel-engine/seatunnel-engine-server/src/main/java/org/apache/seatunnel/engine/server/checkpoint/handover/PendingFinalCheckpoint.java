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

package org.apache.seatunnel.engine.server.checkpoint.handover;

import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.server.checkpoint.ActionState;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointPlan;
import org.apache.seatunnel.engine.server.checkpoint.PendingCheckpoint;
import org.apache.seatunnel.engine.server.checkpoint.TaskStatistics;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.record.Barrier;

import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;

/**
 * End-of-input barrier of a pipeline running on process workers. Each instance retains the exact
 * revision written before dispatch. A callback from this barrier cannot claim a later one.
 */
public final class PendingFinalCheckpoint extends PendingCheckpoint {
    private final Set<TaskLocation> participants;
    private final FinalCheckpointRecord waiting;
    private final FinalCheckpointHandover handover;
    private final BooleanSupplier currentMaster;

    PendingFinalCheckpoint(
            long jobId,
            CheckpointPlan plan,
            Set<Long> unacknowledged,
            Map<Long, TaskStatistics> statistics,
            Map<ActionStateKey, ActionState> states,
            FinalCheckpointRecord waiting,
            FinalCheckpointHandover handover,
            BooleanSupplier currentMaster) {
        super(
                jobId,
                plan.getPipelineId(),
                Barrier.PREPARE_CLOSE_BARRIER_ID,
                waiting.getTimestamp(),
                CheckpointType.COMPLETED_POINT_TYPE,
                unacknowledged,
                statistics,
                states);
        this.participants = plan.getPipelineSubtasks();
        this.waiting = waiting;
        this.handover = handover;
        this.currentMaster = currentMaster;
    }

    /** The barrier ID is shared across attempts. Match the timestamp and task as well. */
    @Override
    public boolean accepts(TaskAcknowledgeOperation acknowledgement) {
        return acknowledgement.getBarrier().getCheckpointType() == getCheckpointType()
                && acknowledgement.getBarrier().getTimestamp() == waiting.getTimestamp()
                && participants.contains(acknowledgement.getTaskLocation());
    }

    @Override
    public boolean requiresDeliveryConfirmation() {
        return true;
    }

    /** An uncertain external commit must never be published as a completed pipeline. */
    @Override
    public boolean complete(Runnable publish, BooleanSupplier notifyTasks) {
        if (!currentMaster.getAsBoolean()) {
            return false;
        }
        FinalCheckpointRecord notifying = handover.notifying(waiting);
        if (notifying == null || !notifyTasks.getAsBoolean() || !handover.confirm(notifying)) {
            return false;
        }
        publish.run();
        return true;
    }
}
