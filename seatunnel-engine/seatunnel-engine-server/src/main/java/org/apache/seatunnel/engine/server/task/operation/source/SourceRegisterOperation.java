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

package org.apache.seatunnel.engine.server.task.operation.source;

import org.apache.seatunnel.common.utils.TemporaryClassLoaderContext;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.operation.WorkerTaskOperation;

import com.hazelcast.cluster.Address;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;

import java.io.IOException;

/** Registers the calling reader with the enumerator on the destination worker. */
public class SourceRegisterOperation extends WorkerTaskOperation {

    private TaskLocation readerTaskID;
    private TaskLocation enumeratorTaskID;

    public SourceRegisterOperation() {}

    public SourceRegisterOperation(TaskLocation readerTaskID, TaskLocation enumeratorTaskID) {
        this.readerTaskID = readerTaskID;
        this.enumeratorTaskID = enumeratorTaskID;
    }

    /** The enumerator receives the registration. The reader is the task being registered. */
    @Override
    public TaskLocation getTargetTaskLocation() {
        return enumeratorTaskID;
    }

    @Override
    public void runInternal() throws Exception {
        TaskGroupContext group = resolveActiveGroup();
        long taskId = getTargetTaskLocation().getTaskID();
        SourceSplitEnumeratorTask<?> task = group.getTaskGroup().getTask(taskId);
        Address readerAddress = getCallerAddress();
        ClassLoader loader = group.getClassLoader(taskId);
        task.getExecutionContext()
                .getTaskExecutionService()
                .asyncExecuteFunction(
                        group,
                        () -> {
                            try (TemporaryClassLoaderContext ignored =
                                    TemporaryClassLoaderContext.of(loader)) {
                                task.receivedReader(readerTaskID, readerAddress);
                            } catch (Exception e) {
                                task.getExecutionContext()
                                        .getOperations()
                                        .sendToMaster(
                                                new CheckpointErrorReportOperation(
                                                        enumeratorTaskID, e));
                            }
                        });
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeObject(readerTaskID);
        out.writeObject(enumeratorTaskID);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        readerTaskID = in.readObject();
        enumeratorTaskID = in.readObject();
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.SOURCE_REGISTER_TYPE;
    }
}
