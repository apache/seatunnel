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
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

/** Check whether the target task group is still executing on this worker. */
public class CheckTaskGroupIsExecutingOperation extends TaskGroupExecutionOperation {
    private Boolean response;

    /** Creates a reader for the legacy location-only message. */
    public CheckTaskGroupIsExecutingOperation() {
        this(false);
    }

    /**
     * Creates a reader for the layout selected by the serializer factory.
     *
     * @param includesExecutionId whether the type carries a long after the location
     */
    public CheckTaskGroupIsExecutingOperation(boolean includesExecutionId) {
        super(includesExecutionId);
    }

    /** @param taskGroupLocation location to target using the legacy wire format */
    public CheckTaskGroupIsExecutingOperation(TaskGroupLocation taskGroupLocation) {
        this(taskGroupLocation, null);
    }

    /**
     * Check one execution. Repeated checks keep their target across redeployments.
     *
     * @param taskGroupLocation logical group location
     * @param executionId target execution, or null to preserve the legacy location-only command
     */
    public CheckTaskGroupIsExecutingOperation(
            TaskGroupLocation taskGroupLocation, Long executionId) {
        super(taskGroupLocation, executionId);
    }

    @Override
    public int getClassId() {
        return operationType(
                TaskDataSerializerHook.CHECK_TASKGROUP_IS_EXECUTING,
                TaskDataSerializerHook.CHECK_TASKGROUP_EXECUTION);
    }

    /** A missing legacy target is reported as stopped, as it was before execution IDs. */
    @Override
    public void runInternal() {
        SeaTunnelServer server = getService();
        if (executionId != null) {
            response =
                    server.getTaskExecutionService()
                            .isTaskGroupExecuting(taskGroupLocation, executionId);
            return;
        }
        try {
            response =
                    server.getTaskExecutionService().getActiveExecutionContext(taskGroupLocation)
                            != null;
        } catch (TaskGroupContextNotFoundException e) {
            response = false;
        }
    }

    /** @return true if the group is executing and matches the execution ID when supplied */
    @Override
    public Object getResponse() {
        return response;
    }

    @Override
    public String getServiceName() {
        return SeaTunnelServer.SERVICE_NAME;
    }
}
