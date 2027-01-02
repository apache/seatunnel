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

package org.apache.seatunnel.engine.server.checkpoint.operation;

import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.serializable.CheckpointDataSerializerHook;

public class CheckpointFinishedOperation extends CheckpointNotificationOperation {

    /** Creates a reader for the original location-only notification. */
    public CheckpointFinishedOperation() {
        this(false);
    }

    /** @param includesExecutionId whether the serialized type carries an execution ID */
    public CheckpointFinishedOperation(boolean includesExecutionId) {
        super(includesExecutionId);
    }

    /** Preserves the original notification for callers without a slot assignment. */
    public CheckpointFinishedOperation(
            TaskLocation taskLocation, long checkpointId, boolean successful) {
        super(taskLocation, checkpointId, successful, null);
    }

    /**
     * Binds this notification to one execution, including when delivered after a retry.
     *
     * @param taskLocation logical subtask location
     * @param checkpointId checkpoint being reported
     * @param successful whether the checkpoint completed successfully
     * @param executionId deployment selected at the start of this notification round
     */
    public CheckpointFinishedOperation(
            TaskLocation taskLocation, long checkpointId, boolean successful, long executionId) {
        super(taskLocation, checkpointId, successful, executionId);
    }

    @Override
    public int getClassId() {
        return operationType(
                CheckpointDataSerializerHook.CHECKPOINT_FINISHED_OPERATOR,
                CheckpointDataSerializerHook.CHECKPOINT_FINISHED_EXECUTION);
    }

    @Override
    void notifyTask(Task task) throws Exception {
        if (successful) {
            task.notifyCheckpointComplete(checkpointId);
        } else {
            task.notifyCheckpointAborted(checkpointId);
        }
    }
}
