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
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;

public class RequestSlotOperation extends TracingOperation implements IdentifiedDataSerializable {

    // Keep the original payload for thread workers. The operation factory selects the layout
    // before deserialization so a truncated sequence cannot turn into an untracked grant.
    private final int typeId;
    private ResourceProfile resourceProfile;
    private long jobID;
    private String sequence;
    private int requestedHeapMb;
    private SlotAndWorkerProfile result;

    public RequestSlotOperation() {
        this(ResourceDataSerializerHook.REQUEST_SLOT_TYPE);
    }

    public RequestSlotOperation(int typeId) {
        this.typeId = typeId;
    }

    public RequestSlotOperation(long jobID, ResourceProfile resourceProfile) {
        this(jobID, resourceProfile, null);
    }

    public RequestSlotOperation(long jobID, ResourceProfile resourceProfile, String sequence) {
        this(jobID, resourceProfile, sequence, 0);
    }

    /** Only a tracked process request carries the heap shared by this job's slots. */
    public RequestSlotOperation(
            long jobID, ResourceProfile resourceProfile, String sequence, int requestedHeapMb) {
        this(
                sequence == null
                        ? ResourceDataSerializerHook.REQUEST_SLOT_TYPE
                        : ResourceDataSerializerHook.REQUEST_SLOT_WITH_SEQUENCE_TYPE);
        this.sequence = sequence;
        this.requestedHeapMb = sequence == null ? 0 : requestedHeapMb;
        this.resourceProfile = resourceProfile;
        this.jobID = jobID;
    }

    @Override
    public void runInternal() throws Exception {
        SeaTunnelServer server = getService();
        SlotService slots = server.getSlotService();
        // Serialize the authority check with the takeover snapshot. A delayed request from the
        // previous master must not create an untracked grant after the new master has synced.
        synchronized (slots) {
            if (getCallerAddress() == null
                    || !getCallerAddress().equals(getNodeEngine().getMasterAddress())
                    || getNodeEngine()
                                    .getClusterService()
                                    .getMember(getCallerAddress(), getCallerUuid())
                            == null) {
                throw new IllegalStateException(
                        "Slot request from former master " + getCallerAddress());
            }
            result =
                    sequence == null
                            ? slots.requestSlot(jobID, resourceProfile)
                            : slots.requestSlot(jobID, resourceProfile, sequence, requestedHeapMb);
        }
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeObject(resourceProfile);
        out.writeLong(jobID);
        if (sequence != null) {
            out.writeString(sequence);
            out.writeInt(requestedHeapMb);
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
        if (typeId == ResourceDataSerializerHook.REQUEST_SLOT_WITH_SEQUENCE_TYPE) {
            sequence = in.readString();
            requestedHeapMb = in.readInt();
            if (requestedHeapMb < 0) {
                throw new IOException("Negative heap request for job " + jobID);
            }
            if (sequence == null || sequence.isEmpty()) {
                throw new IOException("Missing slot request sequence for job " + jobID);
            }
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
        return typeId;
    }
}
