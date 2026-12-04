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

package org.apache.seatunnel.engine.server.resourcemanager.resource;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;

import java.util.Objects;

/** Resource and assignment state of a slot on a cluster member. */
public class SlotAllocation {
    private MemberEndpoint endpoint;
    protected int slotID;
    protected long ownerJobID;
    protected volatile boolean assigned;
    protected ResourceProfile resourceProfile;
    protected String sequence;

    protected SlotAllocation() {}

    public SlotAllocation(MemberEndpoint worker, int slotID, ResourceProfile resourceProfile, String sequence) {
        this.endpoint = worker;
        this.slotID = slotID;
        this.resourceProfile = resourceProfile;
        this.sequence = sequence;
    }

    public MemberEndpoint workerEndpoint() {
        return endpoint;
    }

    protected final void setWorkerEndpoint(MemberEndpoint endpoint) {
        this.endpoint = endpoint;
    }

    /** The 3.1 allocation key compares host and port without an IPv6 interface zone. */
    private MemberEndpoint workerIdentity() {
        MemberEndpoint endpoint = workerEndpoint();
        return endpoint == null ? null : endpoint.withoutIpv6Scope();
    }

    public int getSlotID() {
        return slotID;
    }

    public ResourceProfile getResourceProfile() {
        return resourceProfile;
    }

    public long getOwnerJobID() {
        return ownerJobID;
    }

    public void assign(long jobID) {
        if (assigned) {
            throw new UnsupportedOperationException();
        } else {
            ownerJobID = jobID;
            assigned = true;
        }
    }

    /**
     * Assigns this slot using a token unique to the allocation that is about to become active.
     *
     * <p>The token changes when a fixed slot is released and later reused by the same job. A
     * restored master can therefore distinguish a persisted mapping from a newer assignment of the
     * same physical slot.
     *
     * @param jobID owner of the allocation
     * @param allocationSequence token identifying this allocation
     */
    public void assign(long jobID, String allocationSequence) {
        if (assigned) {
            throw new UnsupportedOperationException();
        }
        ownerJobID = jobID;
        sequence = Objects.requireNonNull(allocationSequence, "allocationSequence");
        assigned = true;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof SlotAllocation)) {
            return false;
        }
        SlotAllocation that = (SlotAllocation) o;
        return slotID == that.slotID
                && Objects.equals(workerIdentity(), that.workerIdentity())
                && sequence.equals(that.sequence);
    }

    @Override
    public int hashCode() {
        return Objects.hash(workerIdentity(), slotID, sequence);
    }

    public String getSequence() {
        return sequence;
    }

    public void unassigned() {
        assigned = false;
    }

    @Override
    public String toString() {
        return "SlotProfile{"
                + "worker="
                + workerEndpoint()
                + ", slotID="
                + slotID
                + ", ownerJobID="
                + ownerJobID
                + ", assigned="
                + assigned
                + ", resourceProfile="
                + resourceProfile
                + ", sequence='"
                + sequence
                + '\''
                + '}';
    }

}
