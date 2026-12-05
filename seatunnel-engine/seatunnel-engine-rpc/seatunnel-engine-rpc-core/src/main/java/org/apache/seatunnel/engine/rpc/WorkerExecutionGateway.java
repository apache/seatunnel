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

import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import java.util.Map;
import java.util.concurrent.Future;

/**
 * Per-member operations used by the worker's executor, including reports to the current
 * coordinator.
 */
public interface WorkerExecutionGateway {
    /** @return member instance name used to identify this worker's threads */
    String instanceName();

    /** Returns whether this member is running and may attempt its next metrics publication. */
    boolean isActive();

    /**
     * Sends one task-group completion report. The worker decides whether to retry a failed attempt.
     *
     * <p>A missing job lets the worker stop reporting. A job being restored may accept the same
     * report later. Implementations preserve these two failure categories across the transport.
     *
     * @param group reporting group, matching the group identified in {@code state}
     * @param state completed execution result
     * @return future retaining the transport's acknowledgement or failure
     */
    Future<?> reportState(TaskGroupLocation group, TaskExecutionState state);

    /**
     * Sends one worker metrics snapshot. The next scheduled collection takes a fresh snapshot.
     *
     * @param metrics metrics indexed by task location
     * @return acknowledgement of this publication
     */
    Future<?> reportMetrics(Map<TaskLocation, SeaTunnelMetricsContext> metrics);
}
