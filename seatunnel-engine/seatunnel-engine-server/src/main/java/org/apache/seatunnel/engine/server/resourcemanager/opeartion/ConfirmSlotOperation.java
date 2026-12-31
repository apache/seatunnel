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
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotRequestId;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;

import com.hazelcast.cluster.Member;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.util.UUID;

/** Confirms receipt of one exact grant before the coordinator can publish pipeline ownership. */
public final class ConfirmSlotOperation extends TracingOperation
        implements IdentifiedDataSerializable {
    private SlotProfile slot;
    private boolean confirmed;

    public ConfirmSlotOperation() {}

    public ConfirmSlotOperation(SlotProfile slot) {
        this.slot = slot;
    }

    @Override
    public void runInternal() {
        UUID issuer = SlotRequestId.issuer(SlotRequestId.fromAllocation(slot.getSequence()));
        if (currentIssuer(this, issuer)) {
            SeaTunnelServer server = getService();
            confirmed = server.getSlotService().confirmSlot(slot);
        }
    }

    /** Use the current member identity, even when a coordinator reuses the same address. */
    static boolean currentIssuer(TracingOperation operation, UUID issuer) {
        var node = operation.getNodeEngine();
        Member master =
                node.getMasterAddress() == null
                        ? null
                        : node.getClusterService().getMember(node.getMasterAddress());
        return issuer != null
                && master != null
                && issuer.equals(master.getUuid())
                && issuer.equals(operation.getCallerUuid());
    }

    @Override
    public Object getResponse() {
        return confirmed;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeObject(slot);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        slot = in.readObject();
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
        return ResourceDataSerializerHook.CONFIRM_PROCESS_SLOT_TYPE;
    }
}
