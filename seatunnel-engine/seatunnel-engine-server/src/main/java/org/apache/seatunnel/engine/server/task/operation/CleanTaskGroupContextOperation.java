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

    /** Limit one worker acknowledgement so a stalled metrics RPC cannot block recovery forever. */
    public static final long ACK_TIMEOUT_SECONDS = 5L;

    private TaskGroupLocation taskGroupLocation;

    public CleanTaskGroupContextOperation() {}

    public CleanTaskGroupContextOperation(TaskGroupLocation taskGroupLocation) {
        this.taskGroupLocation = taskGroupLocation;
    }

    @Override
    public void runInternal() {

        // remove TaskGroupContext for TaskExecutionService
        SeaTunnelServer service = getService();
        service.getLiveOperationRegistry().register(this);
        try {
            service.getTaskExecutionService()
                    .notifyCleanTaskGroupContext(taskGroupLocation)
                    .whenComplete(
                            (ignored, failure) -> {
                                // A failed metrics report has also drained. Cleanup may proceed.
                                try {
                                    service.getLiveOperationRegistry().deregister(this);
                                } finally {
                                    sendResponse(null);
                                }
                            });
        } catch (RuntimeException | Error failure) {
            service.getLiveOperationRegistry().deregister(this);
            throw failure;
        }
    }

    @Override
    public boolean returnsResponse() {
        return false;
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
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        taskGroupLocation = in.readObject();
    }
}
