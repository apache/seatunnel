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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import java.util.Map;

/**
 * Reports worker-side progress to the coordinator.
 *
 * <p>A worker has to tell the coordinator when a task group changes state and hand over the metrics
 * it collected. Both flows are the same on every control plane; only the transport that carries
 * them differs, so the data plane depends on this interface and receives one implementation at
 * assembly time.
 */
@Experimental
public interface CoordinatorReporter {

    /**
     * Reports the state a task group reached. The implementation keeps trying until the coordinator
     * accepts it or the node stops.
     *
     * @param location task group that changed state
     * @param state new state
     */
    void reportTaskStatus(TaskGroupLocation location, TaskExecutionState state);

    /**
     * Hands the metrics collected for the local task groups to the coordinator.
     *
     * @param metrics metrics keyed by task location; may be empty
     */
    void reportMetrics(Map<TaskLocation, SeaTunnelMetricsContext> metrics);

    /**
     * Hands one job lifecycle event to the coordinator.
     *
     * <p>Events are progress notifications, not state transitions: a failed send is logged and
     * dropped so an unavailable coordinator never blocks the data plane.
     *
     * @param event event raised by a task
     */
    void reportEvent(Event event);
}
