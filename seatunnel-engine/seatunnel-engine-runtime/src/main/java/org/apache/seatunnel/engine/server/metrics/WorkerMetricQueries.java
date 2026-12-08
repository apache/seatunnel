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

import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.protocol.MetricSample;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import java.util.List;
import java.util.Set;
import java.util.concurrent.Future;

/**
 * Reads a worker's metric samples on behalf of a coordinator scrape. The returned batch must be
 * decoded with this gateway's {@link MetricSample.Reader}; workers in an upgrading cluster may
 * produce different metric encodings.
 *
 * <p>The caller controls how long to wait for each scrape. A worker absent from the membership view
 * yields a completed future containing null. A worker can still leave after dispatch, in which case
 * the invocation can complete exceptionally.
 */
public interface WorkerMetricQueries extends MetricSample.Reader {
    /**
     * Selects samples by job IDs and metric-name prefixes.
     *
     * @param worker advertised member endpoint to query
     * @param jobIds jobs included in this scrape
     * @param metricPrefixes accepted prefixes used when filtering metric names
     * @return the worker's encoded samples, or null through the future if the worker is absent
     */
    Future<RawJobMetrics> jobs(MemberEndpoint worker, Set<Long> jobIds, String[] metricPrefixes);
    /**
     * Selects samples by task-group location.
     *
     * @param worker advertised member endpoint to query
     * @param locations task groups attributed to this worker by the coordinator
     * @return the worker's encoded samples, or null through the future if the worker is absent
     */
    Future<RawJobMetrics> taskGroups(MemberEndpoint worker, List<TaskGroupLocation> locations);
}
