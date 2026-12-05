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

package org.apache.seatunnel.engine.rpc;

import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import java.util.List;
import java.util.concurrent.CompletionStage;

/**
 * Sends checkpoint commands from a job's coordinator to the worker currently owning a task.
 * Implementations resolve ownership at invocation time because failover may move a task group. Each
 * future completes after its individual worker invocation and carries its failure. The coordinator
 * owns scheduling, checkpoint deadlines and retries.
 */
public interface CheckpointTaskGateway {
    /** Starts the addressed task after registration and any required state restore. */
    CompletionStage<?> start(TaskLocation task);

    /**
     * Delivers the state assigned to this subtask before processing starts.
     *
     * @param task destination in the current execution
     * @param states action states selected by the coordinator for this subtask
     * @return completion of the worker's restore invocation
     */
    CompletionStage<?> restore(TaskLocation task, List<ActionSubtaskState> states);

    /** Injects the coordinator's barrier into the addressed task for propagation downstream. */
    CompletionStage<?> trigger(TaskLocation task, CheckpointBarrier barrier);

    /** Notifies the task that the checkpoint succeeded so its actions may commit. */
    CompletionStage<?> completed(TaskLocation task, long checkpointId);

    /**
     * Delivers the end of a schema-change checkpoint to the task's actions. This callback follows
     * the completion notification so actions can resume after the schema change.
     */
    CompletionStage<?> ended(TaskLocation task, long checkpointId);
}
