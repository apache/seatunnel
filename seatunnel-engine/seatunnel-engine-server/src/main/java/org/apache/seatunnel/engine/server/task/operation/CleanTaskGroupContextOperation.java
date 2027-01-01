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
import org.apache.seatunnel.engine.server.master.cleanup.PipelineCleanupRecord.Target;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.NodeEngine;

import java.io.IOException;

public class CleanTaskGroupContextOperation extends TracingOperation
        implements IdentifiedDataSerializable {

    private TaskGroupLocation taskGroupLocation;
    private long executionId;
    private String sequence;
    private transient boolean asynchronous;

    public CleanTaskGroupContextOperation() {}

    public CleanTaskGroupContextOperation(
            TaskGroupLocation taskGroupLocation, long executionId, String sequence) {
        this.sequence = sequence;
        this.executionId = executionId;
        this.taskGroupLocation = taskGroupLocation;
    }

    /**
     * Initial delivery and retries must address exactly the same execution. A missing or replaced
     * member can no longer host the original in-memory context, so treat it as already cleaned to
     * avoid retrying pending pipeline cleanup indefinitely.
     */
    public static boolean send(NodeEngine node, Target target) throws Exception {
        var member = node.getClusterService().getMember(target.getWorker());
        if (member == null || !SlotProfile.issuedBy(target.getSequence(), member.getUuid())) {
            return true;
        }
        NodeEngineUtil.sendOperationToMemberNode(
                        node,
                        new CleanTaskGroupContextOperation(
                                target.getLocation(),
                                target.getExecutionId(),
                                target.getSequence()),
                        target.getWorker())
                .get();
        return true;
    }

    @Override
    public void runInternal() {

        SeaTunnelServer service = getService();
        service.getTaskExecutionService().closeAllocation(sequence, taskGroupLocation, executionId);
        java.util.concurrent.CompletableFuture<Void> cleanup =
                service.getTaskExecutionService()
                        .notifyCleanTaskGroupContext(taskGroupLocation, executionId)
                        .toCompletableFuture();
        if (cleanup.isDone()) {
            cleanup.join();
            return;
        }
        // Set only after submission succeeds. Rejection uses Hazelcast's normal error response.
        asynchronous = true;
        cleanup.whenComplete((ignored, failure) -> sendResponse(failure));
    }

    @Override
    public boolean returnsResponse() {
        return !asynchronous;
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
        out.writeLong(executionId);
        out.writeString(sequence);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        taskGroupLocation = in.readObject();
        executionId = in.readLong();
        sequence = in.readString();
    }
}
