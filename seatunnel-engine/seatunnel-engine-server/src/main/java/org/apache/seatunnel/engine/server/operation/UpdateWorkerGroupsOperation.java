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

package org.apache.seatunnel.engine.server.operation;

import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupChange;
import org.apache.seatunnel.engine.server.serializable.ClientToServerOperationDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;

import java.io.IOException;
import java.util.Arrays;

/**
 * Applies one change to the worker groups on the active master.
 *
 * <p>The definition is written only by the active master, so a node that receives the REST request
 * but is not the active master forwards it with this operation. It responds asynchronously, because
 * the change writes to the cluster state and may wait for job submissions, which must not happen on
 * an operation thread.
 */
public class UpdateWorkerGroupsOperation extends AsyncOperation {

    private WorkerGroupChange change;

    public UpdateWorkerGroupsOperation() {}

    /** @param change the change to apply on the active master */
    public UpdateWorkerGroupsOperation(WorkerGroupChange change) {
        this.change = change;
    }

    @Override
    protected PassiveCompletableFuture<?> doRun() {
        SeaTunnelServer server = getService();
        return server.getCoordinatorService().updateWorkerGroups(change);
    }

    @Override
    public int getClassId() {
        return ClientToServerOperationDataSerializerHook.UPDATE_WORKER_GROUPS_OPERATION;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeString(change.getType().name());
        out.writeString(change.getGroup());
        out.writeStringArray(change.getWorkers().toArray(new String[0]));
        // A change without a version applies to any version, which no long value can express.
        out.writeBoolean(change.getExpectedVersion() != null);
        if (change.getExpectedVersion() != null) {
            out.writeLong(change.getExpectedVersion());
        }
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        WorkerGroupChange.Type type = WorkerGroupChange.Type.valueOf(in.readString());
        String group = in.readString();
        String[] workers = in.readStringArray();
        Long expectedVersion = in.readBoolean() ? in.readLong() : null;
        change = new WorkerGroupChange(type, group, Arrays.asList(workers), expectedVersion);
    }
}
