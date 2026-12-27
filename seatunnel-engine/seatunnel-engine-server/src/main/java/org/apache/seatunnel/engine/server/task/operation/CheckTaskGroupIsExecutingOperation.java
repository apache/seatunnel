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

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.EOFException;
import java.io.IOException;

public class CheckTaskGroupIsExecutingOperation extends TracingOperation
        implements IdentifiedDataSerializable {

    private TaskGroupLocation taskGroupLocation;
    private boolean includeExecutionId;
    private Object response;

    public CheckTaskGroupIsExecutingOperation() {}

    public CheckTaskGroupIsExecutingOperation(TaskGroupLocation taskGroupLocation) {
        this(taskGroupLocation, false);
    }

    /** Only callers that opt in can receive an execution ID instead of Boolean.TRUE. */
    public CheckTaskGroupIsExecutingOperation(
            TaskGroupLocation taskGroupLocation, boolean includeExecutionId) {
        this.taskGroupLocation = taskGroupLocation;
        this.includeExecutionId = includeExecutionId;
    }

    @Override
    public void runInternal() {
        SeaTunnelServer server = getService();
        try {
            TaskGroupContext context =
                    server.getTaskExecutionService().getActiveExecutionContext(taskGroupLocation);
            response = includeExecutionId ? context.getExecutionId() : Boolean.TRUE;
        } catch (TaskGroupContextNotFoundException e) {
            response = false;
        }
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeObject(taskGroupLocation);
        out.writeBoolean(includeExecutionId);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        taskGroupLocation = in.readObject();
        try {
            includeExecutionId = in.readBoolean();
        } catch (EOFException legacyRequest) {
            // Older masters send only the location and expect a Boolean response.
            includeExecutionId = false;
        }
    }

    @Override
    public String getServiceName() {
        return SeaTunnelServer.SERVICE_NAME;
    }

    @Override
    public Object getResponse() {
        return response;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.CHECK_TASKGROUP_IS_EXECUTING;
    }
}
