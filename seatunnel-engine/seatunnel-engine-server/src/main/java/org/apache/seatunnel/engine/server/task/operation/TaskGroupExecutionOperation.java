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

package org.apache.seatunnel.engine.server.task.operation;

import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;

/**
 * Common wire format for commands that can target one deployment of a task group. The serializer
 * type selects the layout. A location-only message has no extra flag or trailing bytes. An older
 * worker must reject an unknown type before it can run a command against a replacement execution.
 */
abstract class TaskGroupExecutionOperation extends TracingOperation
        implements IdentifiedDataSerializable {

    private final boolean includesExecutionId;
    protected TaskGroupLocation taskGroupLocation;
    protected Long executionId;

    TaskGroupExecutionOperation(boolean includesExecutionId) {
        this.includesExecutionId = includesExecutionId;
    }

    TaskGroupExecutionOperation(TaskGroupLocation location, Long executionId) {
        this(executionId != null);
        this.taskGroupLocation = location;
        this.executionId = executionId;
    }

    @Override
    public final int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    /**
     * Select the same layout for serialization and deserialization, including execution ID zero.
     */
    final int operationType(int locationType, int executionType) {
        if (includesExecutionId) {
            return executionType;
        }
        return locationType;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeObject(taskGroupLocation);
        if (includesExecutionId) {
            out.writeLong(executionId);
        }
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        taskGroupLocation = in.readObject();
        if (includesExecutionId) {
            executionId = in.readLong();
        }
    }
}
