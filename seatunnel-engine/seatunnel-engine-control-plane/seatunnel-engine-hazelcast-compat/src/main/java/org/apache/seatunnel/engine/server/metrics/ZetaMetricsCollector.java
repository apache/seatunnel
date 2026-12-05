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
import org.apache.seatunnel.engine.hazelcast.compat.V31MetricSamples;

import com.hazelcast.cluster.Member;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.collectors.MetricsCollector;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;
import com.hazelcast.logging.ILogger;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import static org.apache.seatunnel.api.common.metrics.MetricTags.JOB_ID;
import static org.apache.seatunnel.api.common.metrics.MetricTags.TASK_GROUP_LOCATION;

public class ZetaMetricsCollector implements MetricsCollector {

    private final Predicate<MetricDescriptor> metricDescriptorPredicate;
    private final MetricsCompressor compressor;
    private final ILogger logger;
    private final UnaryOperator<MetricDescriptor> addPrefixFn;

    public ZetaMetricsCollector(
            Predicate<MetricDescriptor> metricDescriptorPredicate, Member member, ILogger logger) {
        Objects.requireNonNull(member, "member");
        this.logger = Objects.requireNonNull(logger, "logger");

        this.metricDescriptorPredicate = metricDescriptorPredicate;
        this.addPrefixFn = V31MetricSamples.addMemberPrefixFn(member);
        this.compressor = new MetricsCompressor();
    }

    public static Predicate<MetricDescriptor> taskGroups(Set<String> taskGroupLocations) {
        return d -> taskGroupLocations.contains(d.tagValue(TASK_GROUP_LOCATION));
    }

    /** Collects a 3.1.0-compatible blob for the requested jobs using the local member registry. */
    public static RawJobMetrics captureJobs(
            NodeEngineImpl node, Set<Long> jobIds, String[] prefixes, ILogger logger) {
        ZetaMetricsCollector renderer = forJobs(jobIds, prefixes, node.getLocalMember(), logger);
        node.getMetricsRegistry().collect(renderer);
        return renderer.getMetrics();
    }

    /** Collects a 3.1.0-compatible blob for the selected task-group identities. */
    public static RawJobMetrics captureTaskGroups(
            NodeEngineImpl node, Set<String> groups, ILogger logger) {
        ZetaMetricsCollector renderer =
                new ZetaMetricsCollector(taskGroups(groups), node.getLocalMember(), logger);
        node.getMetricsRegistry().collect(renderer);
        return renderer.getMetrics();
    }

    private static ZetaMetricsCollector forJobs(
            Set<Long> jobIds, String[] prefixes, Member member, ILogger logger) {
        return new ZetaMetricsCollector(
                d -> {
                    String tag = d.tagValue(JOB_ID);
                    if (tag == null) {
                        return false;
                    }
                    try {
                        if (!jobIds.contains(Long.parseLong(tag))) {
                            return false;
                        }
                    } catch (NumberFormatException ignored) {
                        return false;
                    }
                    if (prefixes == null || prefixes.length == 0) {
                        return true;
                    }
                    String name = d.metric();
                    if (name != null) {
                        for (String prefix : prefixes) {
                            if (prefix != null && name.startsWith(prefix)) {
                                return true;
                            }
                        }
                    }
                    return false;
                },
                member,
                logger);
    }

    @Override
    public void collectLong(MetricDescriptor descriptor, long value) {
        if (metricDescriptorPredicate.test(descriptor)) {
            compressor.addLong(addPrefixFn.apply(descriptor), value);
        }
    }

    @Override
    public void collectDouble(MetricDescriptor descriptor, double value) {
        if (metricDescriptorPredicate.test(descriptor)) {
            compressor.addDouble(addPrefixFn.apply(descriptor), value);
        }
    }

    @Override
    public void collectException(MetricDescriptor descriptor, Exception e) {
        if (metricDescriptorPredicate.test(descriptor)) {
            logger.warning("Exception when rendering job metrics: " + e, e);
        }
    }

    @Override
    public void collectNoValue(MetricDescriptor descriptor) {}

    public RawJobMetrics getMetrics() {
        return RawJobMetrics.of(compressor.getBlobAndReset());
    }
}
