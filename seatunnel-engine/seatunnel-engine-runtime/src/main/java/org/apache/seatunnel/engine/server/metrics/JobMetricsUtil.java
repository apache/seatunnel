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

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.google.common.collect.Maps;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.Measurement;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.hazelcast.compat.V31MetricSamples;
import org.apache.seatunnel.engine.protocol.MetricSample;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.seatunnel.api.common.metrics.MetricTags.JOB_ID;

public final class JobMetricsUtil extends V31MetricSamples {

    private static ObjectMapper OBJECTMAPPER = new ObjectMapper();

    private JobMetricsUtil() {}

    public static JobMetrics toJobMetrics(List<RawJobMetrics> rawJobMetrics) {
        JobMetricsConsumer consumer = new JobMetricsConsumer();
        for (RawJobMetrics metrics : rawJobMetrics) {
            if (metrics.getBlob() == null) {
                continue;
            }
            consumer.timestamp = metrics.getTimestamp();
            V31MetricSamples.read(metrics.getBlob(), consumer);
        }
        return JobMetrics.of(consumer.metrics);
    }

    public static String toJsonString(Object o) {
        OBJECTMAPPER.configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false);
        try {
            return OBJECTMAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(o);
        } catch (JsonProcessingException e) {
            ObjectNode objectNode = OBJECTMAPPER.createObjectNode();
            objectNode.put("err", "serialize JobMetrics err");
            return objectNode.toString();
        }
    }

    public static Map<Long, JobMetrics> toJobMetricsMap(List<RawJobMetrics> rawJobMetrics) {
        PerJobMetricsConsumer consumer = new PerJobMetricsConsumer();
        for (RawJobMetrics metrics : rawJobMetrics) {
            if (metrics.getBlob() == null) {
                continue;
            }
            consumer.timestamp = metrics.getTimestamp();
            V31MetricSamples.read(metrics.getBlob(), consumer);
        }

        Map<Long, JobMetrics> jobMetricsMap =
                Maps.newHashMapWithExpectedSize(consumer.metrics.size());
        consumer.metrics.forEach(
                (jobId, metrics) -> {
                    jobMetricsMap.put(jobId, JobMetrics.of(metrics));
                });

        return jobMetricsMap;
    }

    private static class PerJobMetricsConsumer implements MetricSample.Receiver {

        final Map<Long, Map<String, List<Measurement>>> metrics = new HashMap<>();
        long timestamp;

        @Override
        public void consumeLong(MetricSample descriptor, long value) {

            String jobId = descriptor.tag(JOB_ID);
            if (jobId == null) {
                return;
            }
            long jobIdLong = Long.parseLong(jobId);
            metrics.computeIfAbsent(jobIdLong, k -> new HashMap<>())
                    .computeIfAbsent(descriptor.name(), k -> new ArrayList<>())
                    .add(measurement(descriptor, value));
        }

        @Override
        public void consumeDouble(MetricSample descriptor, double value) {
            String jobId = descriptor.tag(JOB_ID);
            if (jobId == null) {
                return;
            }
            long jobIdLong = Long.parseLong(jobId);
            metrics.computeIfAbsent(jobIdLong, k -> new HashMap<>())
                    .computeIfAbsent(descriptor.name(), k -> new ArrayList<>())
                    .add(measurement(descriptor, value));
        }

        private Measurement measurement(MetricSample descriptor, Object value) {
            return Measurement.of(descriptor.name(), value, timestamp, descriptor.tags());
        }
    }

    private static class JobMetricsConsumer implements MetricSample.Receiver {

        final Map<String, List<Measurement>> metrics = new HashMap<>();
        long timestamp;

        @Override
        public void consumeLong(MetricSample descriptor, long value) {
            metrics.computeIfAbsent(descriptor.name(), k -> new ArrayList<>())
                    .add(measurement(descriptor, value));
        }

        @Override
        public void consumeDouble(MetricSample descriptor, double value) {
            metrics.computeIfAbsent(descriptor.name(), k -> new ArrayList<>())
                    .add(measurement(descriptor, value));
        }

        private Measurement measurement(MetricSample descriptor, Object value) {
            return Measurement.of(descriptor.name(), value, timestamp, descriptor.tags());
        }
    }
}
