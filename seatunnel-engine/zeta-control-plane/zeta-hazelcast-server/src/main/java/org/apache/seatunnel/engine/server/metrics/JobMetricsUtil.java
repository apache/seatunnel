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

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.hazelcast.compat.V31MetricSamples;

import java.util.List;
import java.util.Map;

public final class JobMetricsUtil extends V31MetricSamples {

    private static ObjectMapper OBJECTMAPPER = new ObjectMapper();

    private JobMetricsUtil() {}

    public static JobMetrics toJobMetrics(List<RawJobMetrics> rawJobMetrics) {
        return JobMetricAggregates.toJobMetrics(rawJobMetrics, V31MetricSamples::read);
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
        return JobMetricAggregates.toJobMetricsMap(rawJobMetrics, V31MetricSamples::read);
    }
}
