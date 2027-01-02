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

import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.ExecutionRef;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.serializable.CheckpointDataSerializerHook;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import lombok.Getter;

import java.io.IOException;

/**
 * Delivers a checkpoint decision to the execution selected by the master. Active and retained
 * contexts share the same admission check. Only lookup may retry, never a mismatched execution or a
 * callback that has already entered connector code.
 */
abstract class CheckpointNotificationOperation extends TaskOperation {
    private final boolean includesExecutionId;
    @Getter protected long checkpointId;
    @Getter protected boolean successful;
    @Getter private Long executionId;

    CheckpointNotificationOperation(boolean includesExecutionId) {
        this.includesExecutionId = includesExecutionId;
    }

    CheckpointNotificationOperation(
            TaskLocation location, long checkpointId, boolean successful, Long executionId) {
        super(location);
        this.checkpointId = checkpointId;
        this.successful = successful;
        this.executionId = executionId;
        this.includesExecutionId = executionId != null;
    }

    @Override
    public final int getFactoryId() {
        return CheckpointDataSerializerHook.FACTORY_ID;
    }

    /** The type ID selects the layout. Legacy messages have no trailing flag or ID. */
    final int operationType(int legacy, int scoped) {
        if (includesExecutionId) {
            return scoped;
        }
        return legacy;
    }

    @Override
    protected final void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeLong(checkpointId);
        out.writeBoolean(successful);
        if (includesExecutionId) {
            out.writeLong(executionId);
        }
    }

    @Override
    protected final void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        checkpointId = in.readLong();
        successful = in.readBoolean();
        if (includesExecutionId) {
            executionId = in.readLong();
        }
    }

    /**
     * Checks the resolved context once, then retains it through the existing checkpoint callback. A
     * legacy notification may only reach a context without a slot assignment.
     *
     * @throws TaskGroupContextNotFoundException if the execution changed or stopped admission
     * @throws Exception if lookup or the connector notification fails
     */
    @Override
    public final void runInternal() throws Exception {
        TaskGroupContext context = resolveCheckpointGroup();
        ExecutionRef target = context.getExecutionRef();
        if ((executionId != null && executionId != context.getExecutionId())
                || (executionId == null
                        && target != null
                        && target.allocationSequence().isPresent())) {
            throw new TaskGroupContextNotFoundException(
                    "Checkpoint "
                            + checkpointId
                            + " for "
                            + taskLocation
                            + " expected execution "
                            + executionId
                            + " but found "
                            + context.getExecutionId());
        }
        context.runCheckpointCallback(taskLocation.getTaskID(), this::notifyTask);
    }

    abstract void notifyTask(Task task) throws Exception;
}
