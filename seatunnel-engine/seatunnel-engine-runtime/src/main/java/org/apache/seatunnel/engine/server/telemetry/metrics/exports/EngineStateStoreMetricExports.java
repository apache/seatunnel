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

import org.apache.seatunnel.engine.server.telemetry.metrics.AbstractCollector;
import org.apache.seatunnel.engine.server.telemetry.metrics.EngineMetricContext;
import org.apache.seatunnel.engine.store.EngineStateStores;

import io.prometheus.client.GaugeMetricFamily;

import java.util.Arrays;
import java.util.List;

public class EngineStateStoreMetricExports extends AbstractCollector {

    public EngineStateStoreMetricExports(EngineMetricContext context) {
        super(context);
    }

    @Override
    public List<MetricFamilySamples> collect() {
        List<String> localLabelNames = clusterLabelNames(ADDRESS, "store", "backend");
        GaugeMetricFamily localOwnedEntries =
                new GaugeMetricFamily(
                        "engine_state_store_local_owned_entries",
                        "Local owned entries of an engine state store on this node",
                        localLabelNames);
        GaugeMetricFamily localBackupEntries =
                new GaugeMetricFamily(
                        "engine_state_store_local_backup_entries",
                        "Local backup entries of an engine state store on this node",
                        localLabelNames);
        GaugeMetricFamily localHeapCostBytes =
                new GaugeMetricFamily(
                        "engine_state_store_local_heap_cost_bytes",
                        "Local heap cost in bytes of an engine state store on this node",
                        localLabelNames);

        EngineStateStores<?, ?, ?, ?> stores = getServer().getEngineContext().getStateStores();
        for (String storeName : stores.localStatisticsNames()) {
            collectStoreMetrics(
                    stores, storeName, localOwnedEntries, localBackupEntries, localHeapCostBytes);
        }

        return Arrays.asList(localOwnedEntries, localBackupEntries, localHeapCostBytes);
    }

    private void collectStoreMetrics(
            EngineStateStores<?, ?, ?, ?> stores,
            String storeName,
            GaugeMetricFamily localOwnedEntries,
            GaugeMetricFamily localBackupEntries,
            GaugeMetricFamily localHeapCostBytes) {
        try {
            stores.localStatistics(storeName)
                    .ifPresent(
                            stats -> {
                                List<String> labels =
                                        labelValues(localAddress(), storeName, stats.getBackend());
                                localOwnedEntries.addMetric(labels, stats.getOwnedEntries());
                                stats.getBackupEntries()
                                        .ifPresent(
                                                count ->
                                                        localBackupEntries.addMetric(
                                                                labels, count));
                                stats.getHeapCostBytes()
                                        .ifPresent(
                                                bytes ->
                                                        localHeapCostBytes.addMetric(
                                                                labels, bytes));
                            });
        } catch (Exception e) {
            logger.warn(
                    String.format("Failed to collect state store metrics, store=%s", storeName), e);
        }
    }
}
