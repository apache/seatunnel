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

public class TaskExecutionState implements Serializable {

    // Same as the previously computed value. Keep this UID for compatible field additions; new
    // reference fields deserialize as null when absent from old instances; consumers must handle
    // that null explicitly. Constructors do not supply defaults during deserialization.
    // Incompatible state changes need an explicit versioned serialization contract.
    private static final long serialVersionUID = -108652017022658969L;

    private final TaskGroupLocation taskGroupLocation;

    private final ExecutionState executionState;

    private final String throwableMsg;

    /**
     * Deployment attempt that produced this terminal state. A value of {@code 0} means unknown (for
     * example a state synthesized by the master or received from an older worker).
     */
    private final long executionId;

    public TaskExecutionState(
            TaskGroupLocation taskGroupLocation,
            ExecutionState executionState,
            Throwable throwable) {
        this(
                taskGroupLocation,
                executionState,
                throwable == null ? "" : ExceptionUtils.getMessage(throwable),
                0L);
    }

    public TaskExecutionState(TaskGroupLocation taskGroupLocation, ExecutionState executionState) {
        this(taskGroupLocation, executionState, (String) null, 0L);
    }

    public TaskExecutionState(
            TaskGroupLocation taskGroupLocation,
            ExecutionState executionState,
            String throwableMsg) {
        this(taskGroupLocation, executionState, throwableMsg, 0L);
    }

    public TaskExecutionState(
            TaskGroupLocation taskGroupLocation, ExecutionState executionState, long executionId) {
        this(taskGroupLocation, executionState, (String) null, executionId);
    }

    public TaskExecutionState(
            TaskGroupLocation taskGroupLocation,
            ExecutionState executionState,
            Throwable throwable,
            long executionId) {
        this(
                taskGroupLocation,
                executionState,
                throwable == null ? "" : ExceptionUtils.getMessage(throwable),
                executionId);
    }

    public TaskExecutionState(
            TaskGroupLocation taskGroupLocation,
            ExecutionState executionState,
            String throwableMsg,
            long executionId) {
        this.taskGroupLocation = taskGroupLocation;
        this.executionState = executionState;
        this.throwableMsg = throwableMsg;
        this.executionId = executionId;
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

    public long getExecutionId() {
        return executionId;
    }
}
