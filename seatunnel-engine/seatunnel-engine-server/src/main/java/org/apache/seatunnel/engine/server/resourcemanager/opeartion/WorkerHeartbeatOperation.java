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

package org.apache.seatunnel.engine.server.resourcemanager.opeartion;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;
import java.util.UUID;

public class WorkerHeartbeatOperation extends Operation implements IdentifiedDataSerializable {

    /**
     * Codec capability advertised in the response to a legacy heartbeat. A legacy master returns no
     * response, so a new worker keeps using the legacy format until a master advertises this
     * version.
     */
    public static final int SUPPORTED_PROFILE_VERSION = 1;

    private WorkerProfile workerProfile;

    public WorkerHeartbeatOperation() {}

    public WorkerHeartbeatOperation(WorkerProfile workerProfile) {
        this.workerProfile = workerProfile;
    }

    @Override
    public void run() throws Exception {
        SeaTunnelServer server = getService();
        // A legacy heartbeat has no member identity on the WorkerProfile wire payload. Bind the
        // actual operation sender so a delayed legacy heartbeat from a retired member incarnation
        // is rejected after a replacement has registered at the same address during negotiation.
        UUID senderMemberUuid = getCallerUuid();
        if (workerProfile != null && senderMemberUuid != null) {
            workerProfile.setProfileMemberUuid(senderMemberUuid.toString());
        }
        server.getCoordinatorService().getResourceManager().heartbeat(workerProfile);
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        out.writeObject(workerProfile);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        workerProfile = in.readObject();
    }

    @Override
    public Object getResponse() {
        return SUPPORTED_PROFILE_VERSION;
    }

    @Override
    public String getServiceName() {
        return SeaTunnelServer.SERVICE_NAME;
    }

    @Override
    public int getFactoryId() {
        return ResourceDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return ResourceDataSerializerHook.WORKER_HEARTBEAT_TYPE;
    }
}
