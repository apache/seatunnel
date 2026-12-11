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
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.EOFException;
import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/**
 * Tells a worker to reconcile its slot table with the master's view after a master failover.
 *
 * <p>The operation no longer wipes the worker's slot table. It carries the assignments the master
 * still records as owned in {@code ownedSlotProfilesIMap} for live jobs, and the worker uses that
 * view (plus its own running task contexts) to recycle only the rest. Matching is by allocation
 * identity — job, slot id and sequence — not by job id alone: a grant that only ever lived in the
 * old master's memory has no durable owner entry, and a job-level check would strand it forever.
 */
public class ResetResourceOperation extends Operation implements IdentifiedDataSerializable {

    /**
     * Assignments the sending master still records as owned for live jobs.
     *
     * <p>{@code null} means the sender did not provide a view (an older master, or the collection
     * failed). The worker then keeps every assignment: a missed reclamation is recoverable, while
     * dropping a live assignment kills a running job.
     */
    private Set<SlotProfile> liveAssignments;

    public ResetResourceOperation() {}

    public ResetResourceOperation(Set<SlotProfile> liveAssignments) {
        this.liveAssignments = liveAssignments;
    }

    public Set<SlotProfile> getLiveAssignments() {
        return liveAssignments == null ? null : Collections.unmodifiableSet(liveAssignments);
    }

    @Override
    public void run() throws Exception {
        SeaTunnelServer server = getService();
        server.getSlotService().reset(liveAssignments);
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
        return ResourceDataSerializerHook.RESET_RESOURCE_TYPE;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        // An absent view is a distinct state from an empty one: absent means "keep everything",
        // empty means "every assignment is reclaimable".
        out.writeBoolean(liveAssignments != null);
        if (liveAssignments == null) {
            return;
        }
        out.writeInt(liveAssignments.size());
        for (SlotProfile assignment : liveAssignments) {
            out.writeObject(assignment);
        }
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        // Older masters send this operation with no extension after the base fields. Treat that
        // as "no view" and keep every assignment instead of failing the read.
        boolean hasView;
        try {
            hasView = in.readBoolean();
        } catch (EOFException e) {
            liveAssignments = null;
            return;
        }
        if (!hasView) {
            liveAssignments = null;
            return;
        }
        int size = in.readInt();
        Set<SlotProfile> assignments = new HashSet<>(Math.max(16, size * 2));
        for (int i = 0; i < size; i++) {
            assignments.add(in.readObject());
        }
        liveAssignments = assignments;
    }
}
