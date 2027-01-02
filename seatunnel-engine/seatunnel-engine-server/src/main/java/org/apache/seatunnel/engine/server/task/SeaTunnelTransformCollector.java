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

package org.apache.seatunnel.engine.server.task;

import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.api.transform.Collector;
import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.engine.server.task.flow.OneInputFlowLifeCycle;

import java.io.IOException;
import java.util.List;

public class SeaTunnelTransformCollector implements Collector<Record<?>> {

    private final List<OneInputFlowLifeCycle<Record<?>>> outputs;

    public SeaTunnelTransformCollector(List<OneInputFlowLifeCycle<Record<?>>> outputs) {
        this.outputs = outputs;
    }

    /** Dispatches a transform output and reports downstream I/O errors as task failures. */
    @Override
    public void collect(Record<?> record) {
        try {
            sendToOutputs(record, outputs);
        } catch (IOException e) {
            throw new TaskRuntimeException(e);
        }
    }

    /**
     * Gives each downstream branch an independent schema change event because transforms can
     * rewrite {@code changeAfter} to describe their own output. Copies are needed only when a
     * schema change event has multiple outputs.
     */
    static void sendToOutputs(Record<?> record, List<OneInputFlowLifeCycle<Record<?>>> outputs)
            throws IOException {
        if (outputs.size() > 1 && record.getData() instanceof SchemaChangeEvent) {
            // Capture the event before any downstream branch updates its schema.
            ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
            byte[] snapshot = SerializationUtils.serialize(record);
            for (OneInputFlowLifeCycle<Record<?>> output : outputs) {
                output.received(SerializationUtils.deserialize(snapshot, classLoader));
            }
            return;
        }
        for (OneInputFlowLifeCycle<Record<?>> output : outputs) {
            output.received(record);
        }
    }

    @Override
    public void close() {}
}
