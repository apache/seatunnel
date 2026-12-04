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
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import java.util.List;
import java.util.Set;

/**
 * Metrics source of a node that runs without Hazelcast.
 *
 * <p>On the quorum control plane a worker pushes its metric snapshots to the coordinator with every
 * heartbeat interval instead of answering pull requests, so there is no second, pull-based copy to
 * return here. Failing loudly is deliberate: an empty blob would look like a worker that collected
 * nothing and hide the difference from a caller that is still using the Hazelcast API.
 */
@Experimental
public final class QuorumTaskMetricsSource implements TaskMetricsSource {

    private static final String MESSAGE =
            "This node reports its task metrics to the coordinator on the quorum control plane; "
                    + "collect them from the coordinator instead of the worker";

    @Override
    public RawJobMetrics collectJobMetrics(Set<Long> runningJobIds, String[] metricNamePrefixes) {
        throw new ClusterUnavailableException(MESSAGE);
    }

    @Override
    public RawJobMetrics collectTaskGroupMetrics(List<TaskGroupLocation> taskGroupLocations) {
        throw new ClusterUnavailableException(MESSAGE);
    }
}
