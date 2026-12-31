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

package org.apache.seatunnel.resource.process.worker.ipc;

import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.resource.process.task.message.TaskMetricsReport;

/**
 * Parent-side callbacks for a single job allocation.
 *
 * <p>Reports may race with slot release or a replacement execution. The listener checks the
 * allocation and execution identities before changing worker-visible state.
 */
public interface TaskIpcListener {
    /**
     * Checks whether the worker still accepts calls from this executor.
     *
     * @return {@code false} once the allocation starts retiring
     */
    boolean isCurrent();

    /** Confirms that the master still assigns this executor's active groups to the parent. */
    boolean renewOwnership();

    /**
     * Records the start of failure cleanup or a terminal state for an execution attempt.
     *
     * @param executionId physical attempt that produced this report
     * @param state cleanup or terminal state and task group location
     */
    void onStatus(long executionId, TaskExecutionState state);

    /**
     * Updates the parent snapshot using the execution ID observed with each task group.
     *
     * @param report task metrics, task names and their execution IDs
     * @param terminal whether this is the last sample of a single execution
     */
    void onMetrics(TaskMetricsReport report, boolean terminal);
}
