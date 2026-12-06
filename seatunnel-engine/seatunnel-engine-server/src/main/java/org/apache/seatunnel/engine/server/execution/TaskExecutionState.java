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
import org.apache.seatunnel.engine.server.metrics.archive.TerminalMetricsSummary;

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

    private final String jobRunId;

    private final int attemptSeq;

    private final Long executionId;

    private final String memberUuid;

    private final TerminalMetricsSummary terminalMetricsSummary;

    public TaskExecutionState(
            TaskGroupLocation taskGroupLocation,
            ExecutionState executionState,
            Throwable throwable) {
        this(
                taskGroupLocation,
                executionState,
                throwable == null ? "" : ExceptionUtils.getMessage(throwable),
                null,
                0,
                null,
                null,
                null);
    }

    public TaskExecutionState(TaskGroupLocation taskGroupLocation, ExecutionState executionState) {
        this(taskGroupLocation, executionState, (String) null, null, 0, null, null, null);
    }

    public TaskExecutionState(
            TaskGroupLocation taskGroupLocation,
            ExecutionState executionState,
            String throwableMsg) {
        this(taskGroupLocation, executionState, throwableMsg, null, 0, null, null, null);
    }

    /**
     * Creates a terminal execution state carrying full execution identity and optional frozen
     * terminal metrics summary.
     *
     * @param taskGroupLocation task group location
     * @param executionState terminal execution state
     * @param throwable optional failure cause
     * @param jobRunId owning job run ID
     * @param attemptSeq monotonic deployment attempt sequence
     * @param executionId unique deployment execution ID
     * @param memberUuid reporting worker member UUID
     * @param terminalMetricsSummary frozen bounded terminal metrics summary, or {@code null}
     */
    public TaskExecutionState(
            TaskGroupLocation taskGroupLocation,
            ExecutionState executionState,
            Throwable throwable,
            String jobRunId,
            int attemptSeq,
            Long executionId,
            String memberUuid,
            TerminalMetricsSummary terminalMetricsSummary) {
        this(
                taskGroupLocation,
                executionState,
                throwable == null ? null : ExceptionUtils.getMessage(throwable),
                jobRunId,
                attemptSeq,
                executionId,
                memberUuid,
                terminalMetricsSummary);
    }

    /**
     * Creates a terminal execution state carrying full execution identity and optional frozen
     * terminal metrics summary.
     *
     * @param taskGroupLocation task group location
     * @param executionState terminal execution state
     * @param throwableMsg optional failure message
     * @param jobRunId owning job run ID
     * @param attemptSeq monotonic deployment attempt sequence
     * @param executionId unique deployment execution ID
     * @param memberUuid reporting worker member UUID
     * @param terminalMetricsSummary frozen bounded terminal metrics summary, or {@code null}
     */
    public TaskExecutionState(
            TaskGroupLocation taskGroupLocation,
            ExecutionState executionState,
            String throwableMsg,
            String jobRunId,
            int attemptSeq,
            Long executionId,
            String memberUuid,
            TerminalMetricsSummary terminalMetricsSummary) {
        this.taskGroupLocation = taskGroupLocation;
        this.executionState = executionState;
        this.throwableMsg = throwableMsg;
        this.jobRunId = jobRunId;
        this.attemptSeq = attemptSeq;
        this.executionId = executionId;
        this.memberUuid = memberUuid;
        this.terminalMetricsSummary = terminalMetricsSummary;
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

    public String getJobRunId() {
        return jobRunId;
    }

    public int getAttemptSeq() {
        return attemptSeq;
    }

    public Long getExecutionId() {
        return executionId;
    }

    public String getMemberUuid() {
        return memberUuid;
    }

    public TerminalMetricsSummary getTerminalMetricsSummary() {
        return terminalMetricsSummary;
    }

    /**
     * Returns an equivalent state without the terminal metrics payload so retries on the state
     * channel do not re-transmit an already-acknowledged metrics blob.
     *
     * @return state copy with {@code terminalMetricsSummary == null}
     */
    public TaskExecutionState withoutTerminalMetricsSummary() {
        if (this.terminalMetricsSummary == null) {
            return this;
        }
        return new TaskExecutionState(
                taskGroupLocation,
                executionState,
                throwableMsg,
                jobRunId,
                attemptSeq,
                executionId,
                memberUuid,
                null);
    }
}
