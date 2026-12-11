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

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;

public class CleanTaskGroupContextOperation extends TracingOperation
        implements IdentifiedDataSerializable {

    private TaskGroupLocation taskGroupLocation;
    private String jobRunId;
    private int attemptSeq;
    private long executionId;
    private boolean canFreeClaim;
    private transient Object response;

    public CleanTaskGroupContextOperation() {}

    public CleanTaskGroupContextOperation(TaskGroupLocation taskGroupLocation) {
        this.taskGroupLocation = taskGroupLocation;
    }

    public CleanTaskGroupContextOperation(
            TaskGroupLocation taskGroupLocation,
            String jobRunId,
            int attemptSeq,
            long executionId,
            boolean canFreeClaim) {
        this.taskGroupLocation = taskGroupLocation;
        this.jobRunId = jobRunId;
        this.attemptSeq = attemptSeq;
        this.executionId = executionId;
        this.canFreeClaim = canFreeClaim;
    }

    @Override
    public void runInternal() {
        SeaTunnelServer service = getService();
        if (jobRunId != null && attemptSeq > 0) {
            this.response =
                    service.getTaskExecutionService()
                            .notifyCleanTaskGroupExecution(
                                    taskGroupLocation,
                                    jobRunId,
                                    attemptSeq,
                                    executionId,
                                    canFreeClaim);
        } else {
            service.getTaskExecutionService().notifyCleanTaskGroupContext(taskGroupLocation);
            this.response = Boolean.TRUE;
        }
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
        return TaskDataSerializerHook.CLEAN_TASKGROUP_CONTEXT_OPERATION;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeObject(taskGroupLocation);
        boolean hasIdentity = jobRunId != null && attemptSeq > 0;
        out.writeBoolean(hasIdentity);
        if (hasIdentity) {
            out.writeString(jobRunId);
            out.writeInt(attemptSeq);
            out.writeLong(executionId);
            out.writeBoolean(canFreeClaim);
        }
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        taskGroupLocation = in.readObject();
        if (in.readBoolean()) {
            jobRunId = in.readString();
            attemptSeq = in.readInt();
            executionId = in.readLong();
            canFreeClaim = in.readBoolean();
        }
    }
}
