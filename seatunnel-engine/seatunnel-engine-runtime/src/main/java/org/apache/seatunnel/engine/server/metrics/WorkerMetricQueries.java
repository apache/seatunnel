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

/** Collects raw metrics from a worker and decodes that backend's metric encoding. */
public interface WorkerMetricQueries extends MetricSample.Reader {
    /** An absent worker completes with null. The caller owns the timeout budget for each scrape. */
    Future<RawJobMetrics> jobs(MemberEndpoint worker, Set<Long> jobIds, String[] metricPrefixes);
    /** Requests only the task groups placed on this worker. */
    Future<RawJobMetrics> taskGroups(MemberEndpoint worker, List<TaskGroupLocation> locations);
}
