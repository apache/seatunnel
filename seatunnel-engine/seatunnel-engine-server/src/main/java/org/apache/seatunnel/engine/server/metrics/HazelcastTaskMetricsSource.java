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
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;

import static org.apache.seatunnel.api.common.metrics.MetricTags.JOB_ID;

/**
 * Reads task metrics from the Hazelcast metrics registry the Hazelcast control plane owns.
 *
 * <p>This keeps the collection code and the exported metric names of the current plane unchanged;
 * the quorum control plane provides its own {@link TaskMetricsSource} when it registers the same
 * RPC handlers.
 */
public class HazelcastTaskMetricsSource implements TaskMetricsSource {

    private static final Logger LOGGER = LoggerFactory.getLogger(HazelcastTaskMetricsSource.class);

    private final NodeEngineImpl nodeEngine;

    /**
     * Creates the source for one node.
     *
     * @param nodeEngine node whose local metrics registry is read
     */
    public HazelcastTaskMetricsSource(NodeEngineImpl nodeEngine) {
        this.nodeEngine = Objects.requireNonNull(nodeEngine, "nodeEngine");
    }

    @Override
    public RawJobMetrics collectJobMetrics(Set<Long> runningJobIds, String[] metricNamePrefixes) {
        Predicate<MetricDescriptor> metricDescriptorPredicate =
                descriptor -> {
                    String jobIdStr = descriptor.tagValue(JOB_ID);
                    if (jobIdStr == null) {
                        return false;
                    }
                    long jobId;
                    try {
                        jobId = Long.parseLong(jobIdStr);
                    } catch (Exception e) {
                        return false;
                    }
                    if (!runningJobIds.contains(jobId)) {
                        return false;
                    }
                    if (metricNamePrefixes == null || metricNamePrefixes.length == 0) {
                        return true;
                    }
                    String metricName = descriptor.metric();
                    if (metricName == null) {
                        return false;
                    }
                    for (String prefix : metricNamePrefixes) {
                        if (prefix != null && metricName.startsWith(prefix)) {
                            return true;
                        }
                    }
                    return false;
                };

        ZetaMetricsCollector collector =
                new ZetaMetricsCollector(
                        metricDescriptorPredicate, nodeEngine.getLocalMember(), LOGGER);
        nodeEngine.getMetricsRegistry().collect(collector);
        return collector.getMetrics();
    }

    @Override
    public RawJobMetrics collectTaskGroupMetrics(List<TaskGroupLocation> taskGroupLocations) {
        JobMetricsCollector collector =
                new JobMetricsCollector(taskGroupLocations, nodeEngine.getLocalMember(), LOGGER);
        nodeEngine.getMetricsRegistry().collect(collector);
        return collector.getMetrics();
    }
}
