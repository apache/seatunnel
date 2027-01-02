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

import java.io.IOException;

/** Request cancellation of a task group. Acknowledgement does not imply that tasks have stopped. */
public class CancelTaskOperation extends TaskGroupExecutionOperation {
    private SlotProfile slotProfile;
    private Boolean response;

    /** Creates a reader for the legacy location-only message. */
    public CancelTaskOperation() {
        this(false);
    }

    /**
     * Creates a reader for the layout selected by the serializer factory.
     *
     * @param includesExecutionId whether the type carries a long after the location
     */
    public CancelTaskOperation(boolean includesExecutionId) {
        super(includesExecutionId);
    }

    /** @param taskGroupLocation location to target using the legacy wire format */
    public CancelTaskOperation(TaskGroupLocation taskGroupLocation) {
        this(taskGroupLocation, null);
    }

    /**
     * Cancel the deployment identified by the caller. Keep the same ID on retries after restore.
     *
     * @param taskGroupLocation logical group location
     * @param executionId target execution, or null to preserve the legacy location-only command
     */
    public CancelTaskOperation(TaskGroupLocation taskGroupLocation, Long executionId) {
        this(taskGroupLocation, executionId, null);
    }

    /**
     * Targets the original allocation even if the deployment request is still in transit. Retries
     * must retain the same allocation and execution ID.
     *
     * @param taskGroupLocation logical group
     * @param executionId deployment ID, required when an allocation is supplied
     * @param slotProfile original allocation, or {@code null} for an execution without a grant
     * @throws IllegalArgumentException if a grant is supplied without an ID
     */
    public CancelTaskOperation(
            TaskGroupLocation taskGroupLocation, Long executionId, SlotProfile slotProfile) {
        super(taskGroupLocation, executionId);
        if (slotProfile != null && executionId == null) {
            throw new IllegalArgumentException(
                    "Cancellation requires an execution ID for an allocation");
        }
        this.slotProfile = slotProfile;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        if (executionId != null) {
            out.writeObject(slotProfile);
        }
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        if (executionId != null) {
            slotProfile = in.readObject();
        }
    }

    @Override
    public int getClassId() {
        return operationType(
                TaskDataSerializerHook.CANCEL_TASK_OPERATOR,
                TaskDataSerializerHook.CANCEL_TASK_EXECUTION);
    }

    /**
     * Request cancellation without waiting for task termination.
     *
     * @throws Exception if the worker cannot process the request
     */
    @Override
    public void runInternal() throws Exception {
        SeaTunnelServer server = getService();
        if (executionId == null) {
            server.getTaskExecutionService().cancelTaskGroup(taskGroupLocation, null);
            return;
        }
        if (slotProfile != null) {
            try {
                SlotContext slot = server.getSlotService().getSlotContext(slotProfile);
                response =
                        server.getTaskExecutionService()
                                .cancelTaskGroup(taskGroupLocation, executionId, slot);
                return;
            } catch (WrongTargetSlotException expired) {
                // Running tasks can outlive their allocation. Only the exact execution can stop.
            }
        }
        response = server.getTaskExecutionService().cancelTaskGroup(taskGroupLocation, executionId);
    }

    /**
     * @return true if the worker still tracks the execution, false if it is absent, or null for the
     *     original location-only command
     */
    @Override
    public Object getResponse() {
        return response;
    }

    @Override
    public String getServiceName() {
        return SeaTunnelServer.SERVICE_NAME;
    }
}
