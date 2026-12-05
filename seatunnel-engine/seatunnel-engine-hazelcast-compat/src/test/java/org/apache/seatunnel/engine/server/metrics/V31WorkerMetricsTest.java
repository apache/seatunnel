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

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.Measurement;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;

import org.junit.jupiter.api.Test;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;

import java.util.List;
import java.util.Map;

import static com.hazelcast.internal.metrics.impl.DefaultMetricDescriptorSupplier.DEFAULT_DESCRIPTOR_SUPPLIER;
import static org.junit.jupiter.api.Assertions.assertEquals;

class V31WorkerMetricsTest {

    @Test
    void readsMemberSamplesWithoutLosingTypesTagsOrPrecision() {
        MetricDescriptor first =
                DEFAULT_DESCRIPTOR_SUPPLIER
                        .get()
                        .withPrefix("test")
                        .withMetric("rows")
                        .withTag("jobId", "7")
                        .withDiscriminator("table", "orders");
        MetricDescriptor second =
                DEFAULT_DESCRIPTOR_SUPPLIER
                        .get()
                        .withPrefix("test")
                        .withMetric("ratio")
                        .withTag("jobId", "9");
        MetricsCompressor compressor = new MetricsCompressor();
        long rows = (1L << 53) + 1;
        compressor.addLong(first, rows);
        compressor.addDouble(second, 0.125d);
        RawJobMetrics raw = RawJobMetrics.of(compressor.getBlobAndReset());

        Map<Long, JobMetrics> grouped = JobMetricsUtil.toJobMetricsMap(List.of(raw));
        Measurement count = grouped.get(7L).get("rows").get(0);
        assertEquals(rows, count.value());
        assertEquals(raw.getTimestamp(), count.timestamp());
        assertEquals(Map.of("jobId", "7", "table", "orders"), count.getTags());
        assertEquals(0.125d, grouped.get(9L).get("ratio").get(0).value());
        assertEquals(
                count.value(),
                JobMetricsUtil.toJobMetrics(List.of(raw)).get("rows").get(0).value());
    }
}
