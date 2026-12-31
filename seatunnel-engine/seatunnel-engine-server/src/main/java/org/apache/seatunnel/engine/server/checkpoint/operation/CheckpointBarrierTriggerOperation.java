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

import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TaskServices;
import org.apache.seatunnel.engine.server.serializable.CheckpointDataSerializerHook;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;
import org.apache.seatunnel.engine.server.task.record.Barrier;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;

@NoArgsConstructor
@Slf4j
public class CheckpointBarrierTriggerOperation extends TaskOperation {
    protected Barrier barrier;

    public CheckpointBarrierTriggerOperation(Barrier barrier, TaskLocation taskLocation) {
        super(taskLocation);
        this.barrier = barrier;
    }

    @Override
    public int getFactoryId() {
        return CheckpointDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return CheckpointDataSerializerHook.CHECKPOINT_BARRIER_TRIGGER_OPERATOR;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeObject(barrier);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        barrier = in.readObject();
    }

    /** Resolve once. A second lookup by position could target a replacement deployment. */
    protected final boolean acceptsBarrier(TaskServices services, TaskGroupContext group) {
        if (barrier.getId() != Barrier.PREPARE_CLOSE_BARRIER_ID) {
            return true;
        }
        return barrier instanceof CheckpointBarrier
                && services.acceptsFinalBarrier(
                        taskLocation.getTaskGroupLocation(),
                        group.getExecutionId(),
                        ((CheckpointBarrier) barrier).getTimestamp());
    }

    @Override
    public void runInternal() throws Exception {
        TaskServices services = getService();
        TaskExecutionService tasks = services.getTaskExecutionService();
        TaskGroupContext group =
                tasks.getActiveExecutionContext(taskLocation.getTaskGroupLocation());
        Task task = group.getTaskGroup().getTask(taskLocation.getTaskID());
        tasks.asyncExecuteBarrier(
                group,
                task,
                () -> {
                    try {
                        if (acceptsBarrier(services, group) && tasks.isActiveExecution(group)) {
                            task.triggerBarrier(barrier);
                        }
                    } catch (Exception e) {
                        tasks.reportCheckpointErrorIfActive(group, taskLocation, e);
                    }
                });
    }
}
