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

import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import lombok.EqualsAndHashCode;

import java.util.Objects;
import java.util.Optional;

/**
 * Identifies the deployment a worker command was issued for. Capture these values when the command
 * is created and keep them unchanged across retries. A task group can be restored at the same
 * location before a delayed cancellation reaches the worker.
 *
 * <p>Snapshot the assignment while it belongs to this deployment. Retaining the slot profile itself
 * would let a later reassignment change the target of an outstanding command.
 */
@EqualsAndHashCode
public final class ExecutionRef {
    private final TaskGroupLocation location;
    private final long executionId;
    private final String allocationSequence;

    private ExecutionRef(TaskGroupImmutableInformation info, String allocationSequence) {
        this.location = Objects.requireNonNull(info.getTaskGroupLocation(), "location");
        this.executionId = info.getExecutionId();
        this.allocationSequence = allocationSequence;
        validateAgainst(info);
    }

    /** Capture the group and execution from the deployment and the original slot grant. */
    public static ExecutionRef of(TaskGroupImmutableInformation info, String allocationSequence) {
        return new ExecutionRef(
                info, Objects.requireNonNull(allocationSequence, "allocationSequence"));
    }

    /** Only a direct local deployment without a slot may omit its assignment. */
    public static ExecutionRef unslotted(TaskGroupImmutableInformation info) {
        return new ExecutionRef(info, null);
    }

    /**
     * Reject a rebuilt or mismatched deployment before admission, including on retries. The worker
     * separately verifies that the captured slot grant is still valid.
     */
    public void validateAgainst(TaskGroupImmutableInformation info) {
        if (location.getJobId() != info.getJobId()
                || !location.equals(info.getTaskGroupLocation())
                || executionId != info.getExecutionId()) {
            throw new IllegalArgumentException(
                    "Deployment does not match " + location + " execution " + executionId);
        }
    }

    public TaskGroupLocation location() {
        return location;
    }

    public long executionId() {
        return executionId;
    }

    /** @return the captured assignment, or empty for a direct unslotted deployment */
    public Optional<String> allocationSequence() {
        return Optional.ofNullable(allocationSequence);
    }
}
