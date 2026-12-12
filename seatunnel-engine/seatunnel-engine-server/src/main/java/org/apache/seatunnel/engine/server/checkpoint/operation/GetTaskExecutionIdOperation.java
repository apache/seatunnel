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

package org.apache.seatunnel.engine.server.checkpoint.operation;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.serializable.CheckpointDataSerializerHook;

import lombok.NoArgsConstructor;

/** Resolves a running deployment only when the current master adopts an existing pipeline. */
@NoArgsConstructor
public class GetTaskExecutionIdOperation extends DeploymentCheckpointOperation {
    private transient long executionId;

    public GetTaskExecutionIdOperation(TaskLocation location) {
        super(location);
    }

    @Override
    public int getFactoryId() {
        return CheckpointDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return CheckpointDataSerializerHook.GET_TASK_EXECUTION_ID;
    }

    @Override
    public void runInternal() {
        requireCurrentMaster();
        SeaTunnelServer server = getService();
        executionId =
                server.getTaskExecutionService()
                        .getExecutionContext(taskLocation.getTaskGroupLocation())
                        .getExecutionId();
    }

    @Override
    public Object getResponse() {
        return executionId;
    }
}
