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

import lombok.AccessLevel;
import lombok.Getter;

import java.util.Objects;

/** Resource and assignment state of a slot on a cluster member. */
public abstract class SlotAllocation {
    public abstract MemberEndpoint workerEndpoint();

    public abstract int getSlotID();

    public abstract ResourceProfile getResourceProfile();

    public abstract long getOwnerJobID();

    public abstract String getSequence();

    protected abstract boolean isAssigned();

    protected abstract void setAssignment(long owner, String sequence, boolean assigned);

    /** Allocates a slot with a transport-independent worker address. */
    public static SlotAllocation create(
            MemberEndpoint worker, int slotID, ResourceProfile resources, String sequence) {
        return new MemberSlotAllocation(worker, slotID, resources, sequence);
    }

    /** The 3.1 allocation key compares host and port without an IPv6 interface zone. */
    private MemberEndpoint workerIdentity() {
        MemberEndpoint endpoint = workerEndpoint();
        return endpoint == null ? null : endpoint.withoutIpv6Scope();
    }

    public void assign(long jobID) {
        if (isAssigned()) {
            throw new UnsupportedOperationException();
        }
        setAssignment(jobID, getSequence(), true);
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
        if (isAssigned()) {
            throw new UnsupportedOperationException();
        }
        setAssignment(
                jobID, Objects.requireNonNull(allocationSequence, "allocationSequence"), true);
    }

    public void unassigned() {
        setAssignment(getOwnerJobID(), getSequence(), false);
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
        return getSlotID() == that.getSlotID()
                && Objects.equals(workerIdentity(), that.workerIdentity())
                && Objects.equals(getSequence(), that.getSequence());
    }

    @Override
    public int hashCode() {
        return Objects.hash(workerIdentity(), getSlotID(), getSequence());
    }

    @Override
    public String toString() {
        return "SlotProfile{"
                + "worker="
                + workerEndpoint()
                + ", slotID="
                + getSlotID()
                + ", ownerJobID="
                + getOwnerJobID()
                + ", assigned="
                + isAssigned()
                + ", resourceProfile="
                + getResourceProfile()
                + ", sequence='"
                + getSequence()
                + '\''
                + '}';
    }

    @Getter
    private static final class MemberSlotAllocation extends SlotAllocation {
        @Getter(AccessLevel.NONE)
        private final MemberEndpoint worker;

        private final int slotID;
        private final ResourceProfile resourceProfile;
        private long ownerJobID;
        private volatile boolean assigned;
        private String sequence;

        private MemberSlotAllocation(
                MemberEndpoint worker, int slotID, ResourceProfile resources, String sequence) {
            this.worker = worker;
            this.slotID = slotID;
            this.resourceProfile = resources;
            this.sequence = sequence;
        }

        @Override
        public MemberEndpoint workerEndpoint() {
            return worker;
        }

        @Override
        protected void setAssignment(long owner, String sequence, boolean assigned) {
            this.ownerJobID = owner;
            this.sequence = sequence;
            this.assigned = assigned;
        }
    }
}
