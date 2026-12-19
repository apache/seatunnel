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

import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.map.EntryProcessor;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/** Updates the reported task snapshots on the owner of a pipeline entry. */
public final class MergeTaskMetricsEntryProcessor
        implements EntryProcessor<
                        PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>, Integer>,
                IdentifiedDataSerializable {

    private Map<TaskLocation, SeaTunnelMetricsContext> pipelineMetrics;

    public MergeTaskMetricsEntryProcessor() {}

    MergeTaskMetricsEntryProcessor(Map<TaskLocation, SeaTunnelMetricsContext> pipelineMetrics) {
        this.pipelineMetrics = pipelineMetrics;
    }

    @Override
    public Integer process(
            Map.Entry<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> entry) {
        Map<TaskLocation, SeaTunnelMetricsContext> current = entry.getValue();
        if (current == null) {
            current = new HashMap<>();
        }
        current.putAll(pipelineMetrics);
        entry.setValue(current);
        return current.size();
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.MERGE_TASK_METRICS_ENTRY_PROCESSOR;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeObject(pipelineMetrics);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        pipelineMetrics = in.readObject();
    }
}
