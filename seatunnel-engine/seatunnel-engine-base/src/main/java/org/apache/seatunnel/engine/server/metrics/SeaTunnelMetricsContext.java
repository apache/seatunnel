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

import org.apache.seatunnel.api.common.metrics.AbstractMetricsContext;
import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.common.metrics.Meter;
import org.apache.seatunnel.api.common.metrics.Metric;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.engine.cluster.metrics.ClusterMetricCollector;

import java.util.Collections;
import java.util.Map;

public class SeaTunnelMetricsContext extends AbstractMetricsContext {
    // Formerly computed by ObjectStreamClass in SeaTunnel 3.1.0.
    private static final long serialVersionUID = -480930666083249041L;

    /** Returns a read-only view of the live instruments, keyed by registration name. */
    public Map<String, Metric> registeredMetrics() {
        return Collections.unmodifiableMap(metrics);
    }

    public void collectMetrics(ClusterMetricCollector collector) {
        metrics.forEach(
                (name, metric) -> {
                    if (metric instanceof Counter) {
                        collector.collect(
                                name, metric.unit().name(), ((Counter) metric).getCount());
                    } else if (metric instanceof Meter) {
                        collector.collect(name, metric.unit().name(), ((Meter) metric).getRate());
                    } else {
                        throw new SeaTunnelException(
                                "The value of Metric does not support "
                                        + metric.getClass().getSimpleName()
                                        + " data type");
                    }
                });
    }
}
