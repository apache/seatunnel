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
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;
import org.apache.seatunnel.engine.server.service.slot.SlotContext;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;

/**
 * Resolve an execution from the original slot allocation. A retry must carry the same allocation,
 * even if another job has since taken the physical slot.
 */
public class ResolveTaskGroupExecutionOperation extends TracingOperation
        implements IdentifiedDataSerializable {
    private TaskGroupLocation location;
    private SlotProfile slotProfile;
    private Long executionId;

    /** Creates a reader for the serializer factory. */
    public ResolveTaskGroupExecutionOperation() {}

    /**
     * @param location logical group whose execution is being recovered
     * @param slotProfile original worker allocation, including its owner and assignment sequence
     */
    public ResolveTaskGroupExecutionOperation(TaskGroupLocation location, SlotProfile slotProfile) {
        this.location = location;
        this.slotProfile = slotProfile;
    }

    /** Treat an expired allocation as absent. Other failures propagate to the caller for retry. */
    @Override
    public void runInternal() {
        SeaTunnelServer server = getService();
        try {
            SlotContext slot = server.getSlotService().getSlotContext(slotProfile);
            executionId = server.getTaskExecutionService().resolveExecutionId(location, slot);
        } catch (WrongTargetSlotException expired) {
            executionId = null;
        }
    }

    /** @return the matching execution ID, or null if the group or allocation no longer matches */
    @Override
    public Object getResponse() {
        return executionId;
    }

    @Override
    public String getServiceName() {
        return SeaTunnelServer.SERVICE_NAME;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.RESOLVE_TASKGROUP_EXECUTION;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeObject(location);
        out.writeObject(slotProfile);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        location = in.readObject();
        slotProfile = in.readObject();
    }
}
