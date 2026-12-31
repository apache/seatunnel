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
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Carries a worker's assignment tokens to the current master in one RPC. */
public class CheckTaskGroupOwnershipOperation extends Operation
        implements IdentifiedDataSerializable {

    static final int MAX_GROUPS = 100_000;

    private List<OwnershipClaim> taskGroups;
    private byte[] response;

    public CheckTaskGroupOwnershipOperation() {}

    public CheckTaskGroupOwnershipOperation(List<OwnershipClaim> taskGroups) {
        this.taskGroups = taskGroups;
    }

    /** The member identity comes from the invocation, never from the serialized claims. */
    @Override
    public void run() {
        SeaTunnelServer server = getService();
        response =
                server.getCoordinatorService()
                        .checkTaskGroupOwnership(getCallerAddress(), getCallerUuid(), taskGroups);
    }

    @Override
    public Object getResponse() {
        return response;
    }

    @Override
    public String getServiceName() {
        return SeaTunnelServer.SERVICE_NAME;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        int size = taskGroups == null ? 0 : taskGroups.size();
        out.writeInt(size);
        for (int i = 0; i < size; i++) {
            OwnershipClaim claim = taskGroups.get(i);
            TaskGroupLocation group = claim.getLocation();
            out.writeLong(group.getJobId());
            out.writeInt(group.getPipelineId());
            out.writeLong(group.getTaskGroupId());
            out.writeString(claim.getSequence());
            out.writeLong(claim.getExecutionId());
            out.writeBoolean(claim.isRetained());
        }
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        int size = in.readInt();
        if (size < 0 || size > MAX_GROUPS) {
            throw new IOException("Invalid ownership check batch size: " + size);
        }
        List<OwnershipClaim> groups = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            groups.add(
                    new OwnershipClaim(
                            new TaskGroupLocation(in.readLong(), in.readInt(), in.readLong()),
                            in.readString(),
                            in.readLong(),
                            in.readBoolean()));
        }
        this.taskGroups = groups;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.CHECK_TASKGROUP_OWNERSHIP_OPERATION;
    }
}
