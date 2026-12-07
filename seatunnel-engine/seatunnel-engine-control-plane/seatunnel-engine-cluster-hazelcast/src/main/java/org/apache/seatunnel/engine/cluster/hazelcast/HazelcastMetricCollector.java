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

package org.apache.seatunnel.engine.cluster.hazelcast;

import org.apache.seatunnel.engine.cluster.metrics.ClusterMetricCollector;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.ProbeLevel;
import com.hazelcast.internal.metrics.ProbeUnit;

/** Preserves the metric labels, types and units understood by 3.1.0 collectors. */
final class HazelcastMetricCollector implements ClusterMetricCollector {
    private final MetricDescriptor descriptor;
    private final MetricsCollectionContext context;

    HazelcastMetricCollector(MetricDescriptor descriptor, MetricsCollectionContext context) {
        this.descriptor = descriptor;
        this.context = context;
    }

    @Override
    public ClusterMetricCollector withTag(String name, String value) {
        return new HazelcastMetricCollector(descriptor.copy().withTag(name, value), context);
    }

    @Override
    public void collect(String name, String unit, long value) {
        context.collect(descriptor.copy(), name, ProbeLevel.INFO, ProbeUnit.valueOf(unit), value);
    }

    @Override
    public void collect(String name, String unit, double value) {
        context.collect(descriptor.copy(), name, ProbeLevel.INFO, ProbeUnit.valueOf(unit), value);
    }
}
