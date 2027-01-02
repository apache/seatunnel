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

package org.apache.seatunnel.engine.server.execution;

import org.apache.seatunnel.common.utils.ExceptionUtils;

import java.io.Serializable;

/** Immutable outcome reported by a worker for a single task group execution. */
public class TaskExecutionState implements Serializable {

    // Same as the previously computed value. Keep this UID for compatible field additions; new
    // reference fields deserialize as null when absent from old instances; consumers must handle
    // that null explicitly. Constructors do not supply defaults during deserialization.
    // Incompatible state changes need an explicit versioned serialization contract.
    private static final long serialVersionUID = -108652017022658969L;

    private final TaskGroupLocation taskGroupLocation;

    private final ExecutionState executionState;

    private final String throwableMsg;

    // Older Java-serialized reports and local synthetic outcomes have no deployment identity.
    private final Long executionId;

    public TaskExecutionState(
            TaskGroupLocation taskGroupLocation,
            ExecutionState executionState,
            Throwable throwable) {
        this(
                taskGroupLocation,
                executionState,
                throwable == null ? "" : ExceptionUtils.getMessage(throwable));
    }

    public TaskExecutionState(TaskGroupLocation taskGroupLocation, ExecutionState executionState) {
        this(taskGroupLocation, executionState, null, null);
    }

    public TaskExecutionState(
            TaskGroupLocation taskGroupLocation,
            ExecutionState executionState,
            String throwableMsg) {
        this(taskGroupLocation, executionState, throwableMsg, null);
    }

    private TaskExecutionState(
            TaskGroupLocation taskGroupLocation,
            ExecutionState executionState,
            String throwableMsg,
            Long executionId) {
        this.taskGroupLocation = taskGroupLocation;
        this.executionState = executionState;
        this.throwableMsg = throwableMsg;
        this.executionId = executionId;
    }

    /**
     * Binds this outcome to the deployment that produced it. A retry must reuse the returned report
     * even if another task group has since been published at the same location.
     *
     * @param id execution ID captured before the worker started preparing the group
     * @return a copy with the original state and diagnostic message
     * @throws IllegalStateException if the report already belongs to a different execution
     */
    public TaskExecutionState withExecutionId(long id) {
        if (executionId != null && executionId != id) {
            throw new IllegalStateException(
                    "Cannot reassign task report for execution " + executionId);
        }
        return new TaskExecutionState(taskGroupLocation, executionState, throwableMsg, id);
    }

    /**
     * Returns the execution that produced this report.
     *
     * @return the deployment ID, or {@code null} for a legacy report or a local state transition
     */
    public Long getExecutionId() {
        return executionId;
    }

    public ExecutionState getExecutionState() {
        return executionState;
    }

    public String getThrowableMsg() {
        return throwableMsg;
    }

    public TaskGroupLocation getTaskGroupLocation() {
        return taskGroupLocation;
    }
}
