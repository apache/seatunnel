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

import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotRequestId;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;

public class RequestSlotOperation extends TracingOperation implements IdentifiedDataSerializable {

    private ResourceProfile resourceProfile;
    private long jobID;
    // Only peers advertising process admission use the extended operation type.
    private String requestId;
    private JobRunIdentity run;
    private Integer requestedHeapMb;
    private SlotAndWorkerProfile result;

    public RequestSlotOperation() {}

    public RequestSlotOperation(long jobID, ResourceProfile resourceProfile) {
        this.resourceProfile = resourceProfile;
        this.jobID = jobID;
    }

    public RequestSlotOperation(long jobID, ResourceProfile resourceProfile, String requestId) {
        this(jobID, resourceProfile);
        this.requestId = requestId;
    }

    public RequestSlotOperation(
            long jobID, ResourceProfile resourceProfile, String requestId, JobRunIdentity run) {
        this(jobID, resourceProfile, requestId, run, null);
    }

    public RequestSlotOperation(
            long jobID,
            ResourceProfile resourceProfile,
            String requestId,
            JobRunIdentity run,
            Integer requestedHeapMb) {
        this(jobID, resourceProfile, requestId);
        this.run = run;
        this.requestedHeapMb = requestedHeapMb;
    }

    @Override
    public void runInternal() throws Exception {
        SeaTunnelServer server = getService();
        var issuer = SlotRequestId.issuer(requestId);
        if (requestId != null && !ConfirmSlotOperation.currentIssuer(this, issuer)) {
            result = new SlotAndWorkerProfile(server.getSlotService().getWorkerProfile(), null);
            return;
        }
        result =
                requestId == null
                        ? server.getSlotService().requestSlot(jobID, resourceProfile)
                        : server.getSlotService()
                                .requestSlot(
                                        jobID, resourceProfile, requestId, run, requestedHeapMb);
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeObject(resourceProfile);
        out.writeLong(jobID);
        if (requestId != null) {
            out.writeString(requestId);
            out.writeBoolean(run != null);
            if (run != null) {
                run.write(out);
            }
            out.writeObject(requestedHeapMb);
        }
    }

    @Override
    public Object getResponse() {
        return result;
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        resourceProfile = in.readObject();
        jobID = in.readLong();
        if (requestId != null) {
            requestId = in.readString();
            run = in.readBoolean() ? JobRunIdentity.read(in) : null;
            requestedHeapMb = in.readObject();
        }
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
        return requestId == null
                ? ResourceDataSerializerHook.REQUEST_SLOT_TYPE
                : ResourceDataSerializerHook.REQUEST_PROCESS_SLOT_TYPE;
    }
}
