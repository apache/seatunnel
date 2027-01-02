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
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

/** Release the retained context of a finished task group. */
public class CleanTaskGroupContextOperation extends TaskGroupExecutionOperation {
    /** Creates a reader for the legacy location-only message. */
    public CleanTaskGroupContextOperation() {
        this(false);
    }

    /**
     * Creates a reader for the layout selected by the serializer factory.
     *
     * @param includesExecutionId whether the type carries a long after the location
     */
    public CleanTaskGroupContextOperation(boolean includesExecutionId) {
        super(includesExecutionId);
    }

    /** @param taskGroupLocation location to target using the legacy wire format */
    public CleanTaskGroupContextOperation(TaskGroupLocation taskGroupLocation) {
        this(taskGroupLocation, null);
    }

    /**
     * Target the original execution even if cleanup is retried after a restore.
     *
     * @param taskGroupLocation logical group location
     * @param executionId target execution, or null to preserve the legacy location-only command
     */
    public CleanTaskGroupContextOperation(TaskGroupLocation taskGroupLocation, Long executionId) {
        super(taskGroupLocation, executionId);
    }

    @Override
    public int getClassId() {
        return operationType(
                TaskDataSerializerHook.CLEAN_TASKGROUP_CONTEXT_OPERATION,
                TaskDataSerializerHook.CLEAN_TASKGROUP_EXECUTION_CONTEXT);
    }

    /**
     * Propagate a pending cleanup to the caller so it can retry with the same execution ID.
     *
     * @throws IllegalStateException if the worker cannot yet confirm that the target has finished
     */
    @Override
    public void runInternal() {
        SeaTunnelServer server = getService();
        server.getTaskExecutionService()
                .notifyCleanTaskGroupContext(taskGroupLocation, executionId);
    }
}
