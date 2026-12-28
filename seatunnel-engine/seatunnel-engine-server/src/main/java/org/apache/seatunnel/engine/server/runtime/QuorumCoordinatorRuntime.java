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

package org.apache.seatunnel.engine.server.runtime;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.identity.EngineIdGenerator;
import org.apache.seatunnel.engine.cluster.membership.WorkerMember;
import org.apache.seatunnel.engine.cluster.membership.WorkerMembership;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.core.job.EngineJobPayloadSerializer;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.rpc.RpcOperation;
import org.apache.seatunnel.engine.server.rpc.WorkerRpcTransport;

import com.hazelcast.cluster.Address;

import java.util.Collection;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * {@link CoordinatorRuntime} for a coordinator running on the quorum control plane.
 *
 * <p>Members are the workers the coordinator currently holds leases for, identifiers come from the
 * coordinator's id-block allocator and worker calls run over the engine gRPC transport, so no
 * Hazelcast member or operation service is involved.
 *
 * <p>The coordinator process hosts no tasks. Service lookup therefore returns {@code null} and the
 * physical plan always deploys remotely; that is the intended behaviour, not a missing piece.
 */
@Experimental
public final class QuorumCoordinatorRuntime implements CoordinatorRuntime {

    private static final TaskPayloadSerializer PAYLOAD_SERIALIZER =
            new EngineJobPayloadSerializer();

    private final WorkerMembership membership;
    private final Address localAddress;
    private final EngineIdGenerator idGenerator;
    private final WorkerRpcTransport workerRpcTransport;
    private final EngineStateStores stateStores;

    /**
     * Creates the runtime of one quorum coordinator.
     *
     * @param membership workers the coordinator currently holds a lease for
     * @param localAddress address the coordinator published to clients and workers
     * @param idGenerator cluster-unique id generator backed by the quorum log
     * @param workerRpcTransport transport to the workers
     * @param stateStores state stores of the controller process
     */
    public QuorumCoordinatorRuntime(
            WorkerMembership membership,
            Address localAddress,
            EngineIdGenerator idGenerator,
            WorkerRpcTransport workerRpcTransport,
            EngineStateStores stateStores) {
        this.membership = Objects.requireNonNull(membership, "membership");
        this.localAddress = Objects.requireNonNull(localAddress, "localAddress");
        this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator");
        this.workerRpcTransport = Objects.requireNonNull(workerRpcTransport, "workerRpcTransport");
        this.stateStores = Objects.requireNonNull(stateStores, "stateStores");
    }

    @Override
    public boolean isMember(Address address) {
        for (WorkerMember member : membership.members()) {
            if (matches(member, address)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public Collection<Address> members() {
        return membership.members().stream()
                .map(QuorumCoordinatorRuntime::toAddress)
                .collect(Collectors.toList());
    }

    @Override
    public Address localAddress() {
        return localAddress;
    }

    @Override
    public EngineIdGenerator idGenerator() {
        return idGenerator;
    }

    @Override
    public WorkerRpcTransport workerRpcTransport() {
        return workerRpcTransport;
    }

    @Override
    public java.util.concurrent.CompletableFuture<Object> callWorker(
            Address worker, RpcOperation operation) {
        Objects.requireNonNull(worker, "worker");
        Objects.requireNonNull(operation, "operation");
        if (!isMember(worker)) {
            throw new ClusterUnavailableException(
                    "Worker "
                            + worker
                            + " is not in the current membership, cannot send "
                            + operation.rpcMethod().qualifiedName());
        }
        return workerRpcTransport.callWorker(worker, operation);
    }

    @Override
    public TaskPayloadSerializer taskPayloadSerializer() {
        return PAYLOAD_SERIALIZER;
    }

    @Override
    public EngineStateStores stateStores() {
        return stateStores;
    }

    @Override
    public <T> T getService(String name) {
        return null;
    }

    private static boolean matches(WorkerMember member, Address address) {
        Address memberAddress = toAddress(member);
        return memberAddress.getPort() == address.getPort()
                && memberAddress.getHost().equals(address.getHost());
    }

    private static Address toAddress(WorkerMember member) {
        String address = member.getAddress();
        int split = address.lastIndexOf(':');
        if (split <= 0 || split == address.length() - 1) {
            throw new IllegalArgumentException(
                    "Worker " + member.getWorkerId() + " has no host:port address: " + address);
        }
        String host = address.substring(0, split);
        int port;
        try {
            port = Integer.parseInt(address.substring(split + 1));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Worker " + member.getWorkerId() + " has a non-numeric port: " + address, e);
        }
        try {
            return new Address(host, port);
        } catch (java.net.UnknownHostException e) {
            throw new IllegalArgumentException(
                    "Worker " + member.getWorkerId() + " has an unresolvable address: " + address,
                    e);
        }
    }
}
