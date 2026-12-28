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
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import java.util.List;
import java.util.Set;

/**
 * Reads the metrics this node reported for the tasks it runs.
 *
 * <p>The operations that answer a metrics request are dispatched through the RPC registry, so they
 * cannot reach a control-plane specific registry. This source is the seam: an implementation reads
 * whichever registry the active control plane owns and returns the same compressed blob the client
 * already parses.
 */
@Experimental
public interface TaskMetricsSource {

    /**
     * Collects the metrics of the running jobs whose tags match the optional name prefixes.
     *
     * @param runningJobIds jobs the caller is interested in
     * @param metricNamePrefixes optional metric name prefixes; {@code null} or empty keeps every
     *     metric of those jobs
     * @return compressed metrics blob
     */
    RawJobMetrics collectJobMetrics(Set<Long> runningJobIds, String[] metricNamePrefixes);

    /**
     * Collects the metrics of the given task groups.
     *
     * @param taskGroupLocations task groups to collect
     * @return compressed metrics blob
     */
    RawJobMetrics collectTaskGroupMetrics(List<TaskGroupLocation> taskGroupLocations);
}
