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

package org.apache.seatunnel.engine.server.telemetry.metrics;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;

import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.prometheus.client.Collector;
import io.prometheus.client.GaugeMetricFamily;

import java.util.ArrayList;
import java.util.List;

public abstract class AbstractCollector extends Collector {

    protected static String CLUSTER = "cluster";
    protected static String ADDRESS = "address";

    protected final Logger logger = LoggerFactory.getLogger(getClass());
    private final EngineMetricContext context;

    protected AbstractCollector(EngineMetricContext context) {
        this.context = context;
    }

    protected boolean isMaster() {
        return context.isMaster();
    }

    protected SeaTunnelServer getServer() {
        return context.server();
    }

    protected CoordinatorService getCoordinatorService() {
        return getServer().getCoordinatorService();
    }

    /**
     * Gets the coordinator after a readiness check without failing a metrics scrape during a master
     * transition.
     *
     * @return the active coordinator, or {@code null} when the coordinator is unavailable
     */
    protected CoordinatorService getReadyCoordinatorService() {
        try {
            return getCoordinatorService();
        } catch (SeaTunnelEngineException e) {
            logger.debug(
                    "Coordinator service is unavailable while collecting metrics; skipping this scrape",
                    e);
            return null;
        }
    }

    // Non-blocking coordinator readiness check; call before getCoordinatorService() in collect().
    protected boolean isCoordinatorReady() {
        return getServer().isCoordinatorActive();
    }

    protected String localAddress() {
        return context.localAddress();
    }

    protected String getClusterName() {
        return context.clusterName();
    }

    protected List<String> labelValues(String... values) {
        List<String> labelValues = new ArrayList<>();
        labelValues.add(getClusterName());
        if (values != null) {
            labelValues.addAll(Lists.newArrayList(values));
        }
        return labelValues;
    }

    protected List<String> clusterLabelNames(String... labels) {
        List<String> labelNames = new ArrayList<>();
        labelNames.add(CLUSTER);
        if (labels != null) {
            labelNames.addAll(Lists.newArrayList(labels));
        }
        return labelNames;
    }

    protected void longMetric(
            GaugeMetricFamily metricFamily, long count, List<String> labelValues) {
        metricFamily.addMetric(labelValues, count);
    }

    protected void intMetric(GaugeMetricFamily metricFamily, int count, List<String> labelValues) {
        metricFamily.addMetric(labelValues, count);
    }
}
