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
import org.apache.seatunnel.engine.server.execution.TaskExecutionLease;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.serializable.CheckpointDataSerializerHook;

import lombok.NoArgsConstructor;

@NoArgsConstructor
public class CheckpointFinishedOperation extends CheckpointNotificationOperation {
    public CheckpointFinishedOperation(
            TaskLocation taskLocation, long checkpointId, boolean successful) {
        super(taskLocation, checkpointId, successful);
    }

    @Override
    public int getClassId() {
        return CheckpointDataSerializerHook.CHECKPOINT_FINISHED_OPERATOR;
    }

    @Override
    void notifyTask(Task task) throws Exception {
        TaskExecutionLease.forTask(task)
                .checkpoint(getCheckpointId(), isSuccessful())
                .awaitPermission();
        if (isSuccessful()) {
            task.notifyCheckpointComplete(getCheckpointId());
        } else {
            task.notifyCheckpointAborted(getCheckpointId());
        }
    }
}
