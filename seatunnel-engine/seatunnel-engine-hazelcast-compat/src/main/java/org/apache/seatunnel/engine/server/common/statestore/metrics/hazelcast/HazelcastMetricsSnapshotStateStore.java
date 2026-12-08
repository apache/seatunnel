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

package org.apache.seatunnel.engine.server.common.statestore.metrics.hazelcast;

import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.compat.hazelcast.WireTaskLocation;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastPartitionedMetricsStore;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;

import java.util.HashMap;
import java.util.Map;

/** Binds the legacy engine metrics API to the Hazelcast store's task keys and payloads. */
public class HazelcastMetricsSnapshotStateStore
        extends HazelcastPartitionedMetricsStore<
                TaskLocation, PipelineLocation, SeaTunnelMetricsContext>
        implements MetricsSnapshotStateStore {

    public HazelcastMetricsSnapshotStateStore(HazelcastInstance member, int partitionCount) {
        super(member, partitionCount, task -> task.getTaskGroupLocation().getPipelineLocation());
    }

    public HazelcastMetricsSnapshotStateStore(
            IMap<Long, Map<TaskLocation, SeaTunnelMetricsContext>> metricsMap, int partitionCount) {
        super(
                metricsMap,
                partitionCount,
                task -> task.getTaskGroupLocation().getPipelineLocation());
    }

    @Override
    protected RuntimeException updateFailure(String message) {
        return new SeaTunnelEngineException(message);
    }

    @Override
    public void merge(Map<TaskLocation, SeaTunnelMetricsContext> snapshot) {
        if (snapshot == null || snapshot.isEmpty()) {
            return;
        }
        Map<TaskLocation, SeaTunnelMetricsContext> wireSnapshot = new HashMap<>(snapshot.size());
        snapshot.forEach((task, metrics) -> wireSnapshot.put(WireTaskLocation.of(task), metrics));
        super.merge(wireSnapshot);
    }

    @Override
    public SeaTunnelMetricsContext get(TaskLocation task) {
        return super.get(task);
    }

    @Override
    public void remove(TaskLocation task) {
        super.remove(task);
    }

    @Override
    public void removePipeline(PipelineLocation pipeline) {
        super.removePipeline(pipeline);
    }

    @Override
    public boolean containsPipeline(PipelineLocation pipeline) {
        return super.containsPipeline(pipeline);
    }
}
