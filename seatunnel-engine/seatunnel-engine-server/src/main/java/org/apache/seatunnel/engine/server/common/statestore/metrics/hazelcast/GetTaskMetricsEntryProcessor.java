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

import com.hazelcast.core.ReadOnly;
import com.hazelcast.map.EntryProcessor;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.util.Map;

/** Returns only the requested task snapshot from a pipeline entry. */
public final class GetTaskMetricsEntryProcessor
        implements EntryProcessor<
                        PipelineLocation,
                        Map<TaskLocation, SeaTunnelMetricsContext>,
                        SeaTunnelMetricsContext>,
                IdentifiedDataSerializable,
                ReadOnly {

    private TaskLocation taskLocation;

    public GetTaskMetricsEntryProcessor() {}

    GetTaskMetricsEntryProcessor(TaskLocation taskLocation) {
        this.taskLocation = taskLocation;
    }

    @Override
    public SeaTunnelMetricsContext process(
            Map.Entry<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> entry) {
        Map<TaskLocation, SeaTunnelMetricsContext> current = entry.getValue();
        return current == null ? null : current.get(taskLocation);
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.GET_TASK_METRICS_ENTRY_PROCESSOR;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeObject(taskLocation);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        taskLocation = in.readObject();
    }
}
