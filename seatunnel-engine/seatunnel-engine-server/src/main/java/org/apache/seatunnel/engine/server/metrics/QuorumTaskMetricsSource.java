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

package org.apache.seatunnel.engine.server.metrics;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Metrics source of a node that runs without Hazelcast.
 *
 * <p>A quorum worker still pushes metric snapshots to the coordinator, but the coordinator also
 * pulls the metrics of one task group or job through the same engine RPC methods the Hazelcast
 * plane uses. This source answers those pulls from the metric contexts of the tasks the worker
 * runs, so cleanup after a pipeline ends sees the same compressed payload on both planes.
 */
@Experimental
public final class QuorumTaskMetricsSource implements TaskMetricsSource {

    private final TaskExecutionService taskExecutionService;

    /**
     * Creates the source for one worker.
     *
     * @param taskExecutionService service that owns this worker's task metric contexts
     */
    public QuorumTaskMetricsSource(TaskExecutionService taskExecutionService) {
        this.taskExecutionService =
                Objects.requireNonNull(taskExecutionService, "taskExecutionService");
    }

    @Override
    public RawJobMetrics collectJobMetrics(Set<Long> runningJobIds, String[] metricNamePrefixes) {
        return taskExecutionService.collectJobMetrics(runningJobIds, metricNamePrefixes);
    }

    @Override
    public RawJobMetrics collectTaskGroupMetrics(List<TaskGroupLocation> taskGroupLocations) {
        return taskExecutionService.collectTaskGroupMetrics(taskGroupLocations);
    }
}
