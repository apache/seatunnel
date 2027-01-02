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

package org.apache.seatunnel.resource.process.allocation;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import lombok.Getter;

import java.util.HashMap;
import java.util.Map;

/** One task group attempt. JobAllocation guards its mutable state. */
public final class TaskGroupDeployment {
    @Getter final TaskGroupLocation group;
    final CompletableFuture<TaskDeployState> result = new CompletableFuture<>();
    @Getter final long id;
    final String sequence;
    final OwnershipClaim claim;
    boolean dispatched;
    boolean terminal;
    boolean finalMetricsReceived;
    boolean retained;
    boolean cancelled;
    private long cleanupStartedAt;
    private String failureMessage;
    final Map<TaskLocation, SeaTunnelMetricsContext> metrics = new HashMap<>();
    final Map<TaskLocation, String> names = new HashMap<>();

    public TaskGroupDeployment(TaskGroupImmutableInformation info, String sequence) {
        this.id = info.getExecutionId();
        this.group = info.getTaskGroupLocation();
        this.sequence = sequence;
        this.claim = new OwnershipClaim(group, sequence, id, false);
    }

    /** A replay of the same deployment observes the original result. */
    public TaskDeployState awaitResult() {
        return result.join();
    }

    /** Duplicate failure reports cannot extend the original cleanup window. */
    void beginCleanup(String message, long now) {
        if (cleanupStartedAt == 0 && !terminal) {
            cleanupStartedAt = now;
            failureMessage = message;
        }
    }

    boolean cleanupExpired(long now) {
        return cleanupStartedAt != 0
                && !terminal
                && now - cleanupStartedAt >= JobAllocation.CLEANUP_GRACE.toNanos();
    }

    /** Identifies the task that forced the entire job JVM to exit. */
    String cleanupTimeoutMessage() {
        String reason = "Cleanup timed out for " + group + " execution " + id;
        if (failureMessage != null && !failureMessage.isEmpty()) {
            reason += ": " + failureMessage;
        }
        return reason;
    }

    String exitMessage(String processFailure) {
        if (failureMessage == null || failureMessage.isEmpty()) {
            return processFailure;
        }
        return failureMessage;
    }
}
