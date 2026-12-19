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

import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;

import java.io.IOException;

/** Binds a checkpoint callback to the worker deployment that owns its target task. */
public abstract class DeploymentCheckpointOperation extends TaskOperation {
    private Long executionId;

    protected DeploymentCheckpointOperation() {}

    protected DeploymentCheckpointOperation(TaskLocation taskLocation) {
        super(taskLocation);
    }

    public DeploymentCheckpointOperation forExecution(long executionId) {
        this.executionId = executionId;
        return this;
    }

    protected int wireType(int legacyType, int fencedType) {
        return executionId == null ? legacyType : fencedType;
    }

    protected TaskGroupContext checkExecution(TaskGroupContext context) {
        if (executionId == null) {
            throw new IllegalStateException(
                    "Checkpoint callback has no deployment ID for " + taskLocation);
        }
        requireCurrentMaster();
        if (executionId != context.getExecutionId()) {
            throw new IllegalStateException(
                    "Checkpoint callback belongs to an earlier deployment of " + taskLocation);
        }
        return context;
    }

    protected void requireCurrentMaster() {
        if (getCallerAddress() == null
                || !getCallerAddress().equals(getNodeEngine().getMasterAddress())) {
            throw new IllegalStateException(
                    "Checkpoint callback from a former master for " + taskLocation);
        }
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        if (executionId != null) {
            out.writeLong(executionId);
        }
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        if (executionId != null) {
            executionId = in.readLong();
        }
    }
}
