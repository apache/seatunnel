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
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.internal.nio.BufferObjectDataInput;
import com.hazelcast.internal.nio.ConnectionListener;
import com.hazelcast.internal.nio.Packet;
import com.hazelcast.internal.server.NetworkStats;
import com.hazelcast.internal.server.Server;
import com.hazelcast.internal.server.ServerConnection;
import com.hazelcast.internal.server.ServerConnectionManager;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.TargetAware;

import java.io.IOException;
import java.io.InputStream;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Carries the periodic Worker heartbeat to the active master.
 *
 * <p>Two payload formats share the same operation state. The legacy format writes the whole {@link
 * WorkerProfile} object graph and is the format every release decodes. The compact format writes
 * the worker address, capacity, available resource, attributes and load once, plus the exact
 * identity of every slot, and is selected only for a master that advertised that it can decode it
 * (see {@link org.apache.seatunnel.engine.server.service.slot.FixedSlotHeartbeatNegotiator}).
 *
 * <p>The format is part of the operation identity, not of the payload: {@link #getClassId()}
 * returns {@link ResourceDataSerializerHook#FIXED_SLOT_HEARTBEAT_TYPE} for the compact format and
 * {@link ResourceDataSerializerHook#WORKER_HEARTBEAT_TYPE} for the legacy one, and the receiving
 * factory reconstructs the matching instance. Within the compact format the field order is: worker
 * address, worker capacity, available resource, attributes, load, the default sequence, then the
 * assigned and unassigned slot arrays. Each slot writes its id, owner job, assigned flag and
 * resource, and shares the default sequence unless its own sequence differs. A slot that is not an
 * exact {@link SlotProfile} with the shared worker address and an exact {@link ResourceProfile}
 * falls back to object serialization, and a slot count that cannot fit in the remaining frame is
 * rejected before the array is allocated.
 */
public class WorkerHeartbeatOperation extends Operation
        implements IdentifiedDataSerializable, TargetAware {

    /**
     * Codec version a master advertises when it can decode the compact fixed-slot heartbeat.
     *
     * <p>It is returned as the response of every heartbeat this release receives, so a Worker
     * learns the destination capability before it changes the payload format. An older master
     * returns nothing, which keeps the Worker on the legacy format.
     */
    public static final int COMPACT_HEARTBEAT_VERSION = 1;

    private boolean compactFixedSlots;
    // Sender-only identity, checked by Hazelcast on each invocation attempt before serialization.
    private transient UUID negotiatedMaster;
    private WorkerProfile workerProfile;

    public WorkerHeartbeatOperation() {
        this(false);
    }

    /** Selects the on-wire format for the operation created by the serializer factory. */
    public WorkerHeartbeatOperation(boolean compactFixedSlots) {
        this.compactFixedSlots = compactFixedSlots;
    }

    /**
     * Builds a heartbeat with an explicitly selected payload format.
     *
     * <p>The caller must not select the compact format from its local configuration alone: the
     * destination has to advertise that it can decode the type, otherwise the operation is rejected
     * before the resource manager sees it.
     *
     * @param workerProfile profile reported to the master
     * @param compactFixedSlots whether the compact fixed-slot payload is used
     */
    public WorkerHeartbeatOperation(WorkerProfile workerProfile, boolean compactFixedSlots) {
        this(compactFixedSlots);
        this.workerProfile = workerProfile;
    }

    /** Associates an outgoing heartbeat with the member that advertised the compact codec. */
    public WorkerHeartbeatOperation(WorkerProfile workerProfile, UUID negotiatedMaster) {
        this(workerProfile, negotiatedMaster != null);
        this.negotiatedMaster = negotiatedMaster;
    }

    /**
     * Hazelcast can resolve a reused socket to another member when invoking or retrying. Downgrade
     * before the serializer chooses the operation type for this attempt.
     */
    @Override
    public void setTarget(Address address) {
        if (compactFixedSlots && negotiatedMaster != null) {
            Member member = getNodeEngine().getClusterService().getMember(address);
            compactFixedSlots = member != null && negotiatedMaster.equals(member.getUuid());
        }
    }

    /**
     * Hazelcast 5.1 selects the socket after setTarget. Check that exact socket before
     * OutboundOperationHandler serializes this attempt. A null connection means Hazelcast will
     * transmit by address, so only the legacy type is safe on that path.
     */
    public ServerConnectionManager bindHeartbeatConnection(ServerConnectionManager delegate) {
        return new HeartbeatConnections(delegate);
    }

    private final class HeartbeatConnections implements ServerConnectionManager {
        private final ServerConnectionManager delegate;

        private HeartbeatConnections(ServerConnectionManager delegate) {
            this.delegate = delegate;
        }

        private ServerConnection checkRecipient(ServerConnection connection) {
            if (connection == null
                    || negotiatedMaster == null
                    || !negotiatedMaster.equals(connection.getRemoteUuid())) {
                compactFixedSlots = false;
            }
            return connection;
        }

        @Override
        public ServerConnection getOrConnect(Address address, int streamId) {
            return checkRecipient(delegate.getOrConnect(address, streamId));
        }

        @Override
        public ServerConnection getOrConnect(Address address, boolean silent, int streamId) {
            return checkRecipient(delegate.getOrConnect(address, silent, streamId));
        }

        @Override
        public ServerConnection get(Address address, int streamId) {
            return checkRecipient(delegate.get(address, streamId));
        }

        @Override
        public Collection<ServerConnection> getConnections() {
            return delegate.getConnections();
        }

        @Override
        public List<ServerConnection> getAllConnections(Address address) {
            return delegate.getAllConnections(address);
        }

        @Override
        public boolean register(
                Address primary,
                Address target,
                Collection<Address> aliases,
                UUID uuid,
                ServerConnection connection,
                int plane) {
            return delegate.register(primary, target, aliases, uuid, connection, plane);
        }

        @Override
        public boolean transmit(Packet packet, Address target, int streamId) {
            return delegate.transmit(packet, target, streamId);
        }

        @Override
        public NetworkStats getNetworkStats() {
            return delegate.getNetworkStats();
        }

        @Override
        public Server getServer() {
            return delegate.getServer();
        }

        @Override
        public void addConnectionListener(ConnectionListener<ServerConnection> listener) {
            delegate.addConnectionListener(listener);
        }

        @Override
        public void accept(Packet packet) {
            delegate.accept(packet);
        }
    }

    @Override
    public void run() throws Exception {
        SeaTunnelServer server = getService();
        server.getCoordinatorService().getResourceManager().heartbeat(workerProfile);
    }

    /**
     * Advertises the heartbeat codec of this master to the Worker that sent the heartbeat.
     *
     * <p>This is what makes the compact format safe during a rolling upgrade: a Worker only uses it
     * after this release answered, and an older master, which does not override this method, keeps
     * answering {@code null} and therefore keeps its Workers on the legacy payload.
     *
     * @return the compact heartbeat codec version supported by this master
     */
    @Override
    public Object getResponse() {
        return COMPACT_HEARTBEAT_VERSION;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        if (!compactFixedSlots) {
            out.writeObject(workerProfile);
            return;
        }

        Address worker = workerProfile.getAddress();
        SlotProfile[] assigned = workerProfile.getAssignedSlots();
        SlotProfile[] free = workerProfile.getUnassignedSlots();
        SlotProfile representative =
                free.length > 0 ? free[0] : (assigned.length > 0 ? assigned[0] : null);
        String defaultSequence = representative == null ? null : representative.getSequence();
        out.writeObject(worker);
        out.writeObject(workerProfile.getProfile());
        out.writeObject(workerProfile.getUnassignedResource());
        out.writeObject(workerProfile.getAttributes());
        out.writeObject(workerProfile.getSystemLoadInfo());
        out.writeString(defaultSequence);
        writeSlots(out, assigned, worker, defaultSequence);
        writeSlots(out, free, worker, defaultSequence);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        workerProfile = compactFixedSlots ? readFixedWorkerProfile(in) : in.readObject();
    }

    static WorkerProfile readFixedWorkerProfile(ObjectDataInput in) throws IOException {
        Address worker = in.readObject();
        ResourceProfile capacity = in.readObject();
        ResourceProfile available = in.readObject();
        Map<String, String> attributes = in.readObject();
        SystemLoadInfo systemLoadInfo = in.readObject();
        String defaultSequence = in.readString();
        WorkerProfile profile =
                new WorkerProfile(
                        worker,
                        capacity,
                        available,
                        false,
                        readSlots(in, worker, defaultSequence),
                        readSlots(in, worker, defaultSequence),
                        attributes);
        profile.setSystemLoadInfo(systemLoadInfo);
        return profile;
    }

    private static void writeSlots(
            ObjectDataOutput out, SlotProfile[] slots, Address worker, String defaultSequence)
            throws IOException {
        out.writeInt(slots.length);
        for (SlotProfile slot : slots) {
            boolean compact =
                    slot != null
                            && slot.getClass() == SlotProfile.class
                            && worker != null
                            && worker.equals(slot.getWorker())
                            && slot.getResourceProfile() != null
                            && slot.getResourceProfile().getClass() == ResourceProfile.class;
            out.writeBoolean(compact);
            if (compact) {
                slot.writeFixedHeartbeatData(out, defaultSequence);
            } else {
                out.writeObject(slot);
            }
        }
    }

    private static SlotProfile[] readSlots(
            ObjectDataInput in, Address worker, String defaultSequence) throws IOException {
        int count = in.readInt();
        if (count < 0
                || (in instanceof BufferObjectDataInput
                        && in instanceof InputStream
                        && count > ((InputStream) in).available())) {
            throw new IOException("Invalid fixed-slot heartbeat count: " + count);
        }
        SlotProfile[] slots = new SlotProfile[count];
        for (int index = 0; index < count; index++) {
            slots[index] =
                    in.readBoolean()
                            ? SlotProfile.readFixedHeartbeatData(in, worker, defaultSequence)
                            : in.readObject();
        }
        return slots;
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
        return compactFixedSlots
                ? ResourceDataSerializerHook.FIXED_SLOT_HEARTBEAT_TYPE
                : ResourceDataSerializerHook.WORKER_HEARTBEAT_TYPE;
    }
}
