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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.Checkpoint;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.beust.jcommander.internal.Nullable;
import lombok.Getter;
import lombok.Setter;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.function.BooleanSupplier;

public class PendingCheckpoint implements Checkpoint {
    private static final Logger LOG = LoggerFactory.getLogger(PendingCheckpoint.class);
    private final long jobId;

    private final int pipelineId;

    private final long checkpointId;

    private final long triggerTimestamp;

    private final CheckpointType checkpointType;

    // The coordinator transfers this set to one checkpoint. Only ACK writers touch it.
    private final Set<Long> notYetAcknowledgedTasks;
    private final int totalSubtasks;
    private volatile int acknowledgedSubtasks;
    private volatile boolean fullyAcknowledged;

    private final Map<Long, TaskStatistics> taskStatistics;

    private final Map<ActionStateKey, ActionState> actionStates;

    private final CompletableFuture<CompletedCheckpoint> completableFuture;

    @Getter private CheckpointException failureCause;

    @Setter ScheduledFuture<?> checkpointTimeOutFuture;

    public PendingCheckpoint(
            long jobId,
            int pipelineId,
            long checkpointId,
            long triggerTimestamp,
            CheckpointType checkpointType,
            Set<Long> notYetAcknowledgedTasks,
            Map<Long, TaskStatistics> taskStatistics,
            Map<ActionStateKey, ActionState> actionStates) {
        this.jobId = jobId;
        this.pipelineId = pipelineId;
        this.checkpointId = checkpointId;
        this.triggerTimestamp = triggerTimestamp;
        this.checkpointType = checkpointType;
        this.notYetAcknowledgedTasks = notYetAcknowledgedTasks;
        this.fullyAcknowledged = notYetAcknowledgedTasks.isEmpty();
        this.taskStatistics = taskStatistics;
        // Idle tasks may have statistics without owing an acknowledgement.
        this.totalSubtasks =
                taskStatistics.values().stream().mapToInt(TaskStatistics::getParallelism).sum();
        this.actionStates = actionStates;
        this.completableFuture = new CompletableFuture<>();
    }

    @Override
    public long getCheckpointId() {
        return this.checkpointId;
    }

    @Override
    public int getPipelineId() {
        return this.pipelineId;
    }

    @Override
    public long getJobId() {
        return this.jobId;
    }

    @Override
    public long getCheckpointTimestamp() {
        return this.triggerTimestamp;
    }

    @Override
    public CheckpointType getCheckpointType() {
        return this.checkpointType;
    }

    protected Map<Long, TaskStatistics> getTaskStatistics() {
        return taskStatistics;
    }

    protected Map<ActionStateKey, ActionState> getActionStates() {
        return actionStates;
    }

    public PassiveCompletableFuture<CompletedCheckpoint> getCompletableFuture() {
        return new PassiveCompletableFuture<>(completableFuture);
    }

    /** Regular checkpoint IDs identify one barrier. Final markers can impose stricter checks. */
    public boolean accepts(TaskAcknowledgeOperation acknowledgement) {
        return true;
    }

    /** Whether dispatch must observe the delivery RPCs even with periodic checkpoints disabled. */
    public boolean requiresDeliveryConfirmation() {
        return false;
    }

    /**
     * Publish the durable checkpoint before notifying tasks. A final handover marker has no
     * snapshot to persist and can only publish success after its commit is confirmed.
     *
     * @param publish record the completed checkpoint and update monitoring
     * @param notifyTasks deliver completion and end notifications to all participating tasks
     * @return whether the current attempt can remove the pending checkpoint
     */
    public boolean complete(Runnable publish, BooleanSupplier notifyTasks) {
        publish.run();
        return notifyTasks.getAsBoolean();
    }

    public void acknowledgeTask(
            TaskLocation taskLocation,
            List<ActionSubtaskState> states,
            SubtaskStatus subtaskStatus) {
        LOG.debug("acknowledgeTask states [{}]", states);
        synchronized (this) {
            Long taskId = taskLocation.getTaskID();
            if (completableFuture.isDone() || !notYetAcknowledgedTasks.contains(taskId)) {
                return;
            }

            long stateSize = 0;
            for (ActionSubtaskState state : states) {
                ActionState actionState = actionStates.get(state.getStateKey());
                if (actionState == null) {
                    continue;
                }
                for (byte[] bytes : state.getState()) {
                    if (bytes != null) {
                        stateSize += bytes.length;
                    }
                }
                actionState.reportState(state.getIndex(), state);
            }
            TaskStatistics statistics = taskStatistics.get(taskLocation.getTaskVertexId());
            if (statistics.reportSubtaskStatistics(
                    new SubtaskStatistics(
                            taskLocation.getTaskIndex(),
                            System.currentTimeMillis(),
                            stateSize,
                            subtaskStatus))) {
                acknowledgedSubtasks++;
            }

            // Publish completion only after every participant's state and statistics are visible.
            notYetAcknowledgedTasks.remove(taskId);
            if (!notYetAcknowledgedTasks.isEmpty()) {
                return;
            }
            fullyAcknowledged = true;
        }

        // A completion callback may enter the coordinator or wait for task notifications.
        LOG.debug("checkpoint is full ack!");
        completableFuture.complete(toCompletedCheckpoint());
    }

    protected boolean isFullyAcknowledged() {
        return fullyAcknowledged;
    }

    private CompletedCheckpoint toCompletedCheckpoint() {
        return new CompletedCheckpoint(
                jobId,
                pipelineId,
                checkpointId,
                triggerTimestamp,
                checkpointType,
                System.currentTimeMillis(),
                actionStates,
                taskStatistics);
    }

    public void abortCheckpoint(CheckpointCloseReason closedReason, @Nullable Throwable cause) {
        if (closedReason.equals(CheckpointCloseReason.CHECKPOINT_COORDINATOR_RESET)
                || closedReason.equals(CheckpointCloseReason.PIPELINE_END)) {
            completableFuture.complete(null);
        } else {
            this.failureCause = new CheckpointException(closedReason, cause);
            completableFuture.completeExceptionally(failureCause);
        }
    }

    // Avoid memory leak in ScheduledThreadPoolExecutor due to overly long timeout settings causing
    // numerous completed checkpoints to remain
    public void abortCheckpointTimeoutFutureWhenIsCompleted() {
        if (checkpointTimeOutFuture == null) {
            return;
        }
        checkpointTimeOutFuture.cancel(false);
    }

    public String getInfo() {
        return String.format(
                "%s/%s/%s, %s",
                this.getJobId(),
                this.getPipelineId(),
                this.getCheckpointId(),
                this.getCheckpointType());
    }

    public int getAcknowledgedSubtasks() {
        return acknowledgedSubtasks;
    }

    public int getTotalSubtasks() {
        return totalSubtasks;
    }
}
