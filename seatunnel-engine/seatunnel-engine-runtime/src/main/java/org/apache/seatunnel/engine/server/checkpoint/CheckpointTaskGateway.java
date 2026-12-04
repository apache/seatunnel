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

import org.apache.seatunnel.engine.server.execution.TaskLocation;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Sends checkpoint commands from a job's coordinator to the worker currently owning a task.
 * Implementations resolve ownership at invocation time because failover may move a task group.
 * Each future completes after its individual worker invocation and carries its failure. The
 * coordinator owns scheduling, checkpoint deadlines and retries.
 */
public interface CheckpointTaskGateway {
    CompletableFuture<Void> start(TaskLocation task);

    CompletableFuture<Void> restore(TaskLocation task, List<ActionSubtaskState> states);

    CompletableFuture<Void> trigger(TaskLocation task, CheckpointBarrier barrier);

    CompletableFuture<Void> completed(TaskLocation task, long checkpointId);

    CompletableFuture<Void> ended(TaskLocation task, long checkpointId);
}
