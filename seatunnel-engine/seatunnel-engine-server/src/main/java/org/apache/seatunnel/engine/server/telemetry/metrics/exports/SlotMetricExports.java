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

package org.apache.seatunnel.engine.server.telemetry.metrics.exports;

import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.telemetry.metrics.AbstractCollector;

import com.hazelcast.instance.impl.Node;
import io.prometheus.client.Collector;
import io.prometheus.client.GaugeMetricFamily;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Exports finite slot capacity from the active master's heartbeat-derived worker view. Dynamic or
 * mixed-mode clusters have no meaningful finite total and omit these families.
 */
public class SlotMetricExports extends AbstractCollector implements Collector.Describable {

    public SlotMetricExports(Node node) {
        super(node);
    }

    /**
     * Reserves metric names without reading coordinator state during collector registration.
     * Telemetry registration must remain independent of asynchronous master activation.
     */
    @Override
    public List<MetricFamilySamples> describe() {
        return Arrays.asList(
                new MetricFamilySamples(
                        "seatunnel_cluster_slots_total",
                        Type.GAUGE,
                        "Total fixed slots",
                        Collections.emptyList()),
                new MetricFamilySamples(
                        "seatunnel_cluster_slots_assigned",
                        Type.GAUGE,
                        "Assigned fixed slots",
                        Collections.emptyList()),
                new MetricFamilySamples(
                        "seatunnel_cluster_slots_unassigned",
                        Type.GAUGE,
                        "Unassigned fixed slots",
                        Collections.emptyList()));
    }

    /**
     * Collects all three gauges from the same observed profiles without initializing resources. A
     * missing or transitioning coordinator omits the families instead of advertising zero capacity.
     */
    @Override
    public List<MetricFamilySamples> collect() {
        List<MetricFamilySamples> samples = new ArrayList<>();
        if (!isMaster() || !isCoordinatorReady()) {
            return samples;
        }
        CoordinatorService coordinator = getReadyCoordinatorService();
        if (coordinator == null) {
            return samples;
        }
        ResourceManager resources = coordinator.getInitializedResourceManager();
        if (resources == null) {
            return samples;
        }

        List<WorkerProfile> workers = new ArrayList<>(resources.getRegisterWorker().values());
        // An empty dynamic cluster must not look like a fixed cluster with zero capacity.
        if (workers.isEmpty()
                && getServer()
                        .getSeaTunnelConfig()
                        .getEngineConfig()
                        .getSlotServiceConfig()
                        .isDynamicSlot()) {
            return samples;
        }
        long assigned = 0;
        long unassigned = 0;
        for (WorkerProfile worker : workers) {
            if (worker.isDynamicSlot()
                    || worker.getAssignedSlots() == null
                    || worker.getUnassignedSlots() == null) {
                // Never advertise a partial fixed-slot total as the entire cluster capacity.
                return samples;
            }
            assigned += worker.getAssignedSlots().length;
            unassigned += worker.getUnassignedSlots().length;
        }
        addGauge(
                samples,
                "seatunnel_cluster_slots_total",
                "Total fixed slots",
                assigned + unassigned);
        addGauge(samples, "seatunnel_cluster_slots_assigned", "Assigned fixed slots", assigned);
        addGauge(
                samples,
                "seatunnel_cluster_slots_unassigned",
                "Unassigned fixed slots",
                unassigned);
        // Discard this scrape if leadership changed while reading the resource view.
        return isMaster() && isCoordinatorReady() ? samples : new ArrayList<>();
    }

    private void addGauge(List<MetricFamilySamples> samples, String name, String help, long value) {
        GaugeMetricFamily gauge = new GaugeMetricFamily(name, help, clusterLabelNames());
        gauge.addMetric(labelValues(), value);
        samples.add(gauge);
    }
}
