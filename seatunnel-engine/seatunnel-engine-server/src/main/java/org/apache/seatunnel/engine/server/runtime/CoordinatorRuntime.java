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
import org.apache.seatunnel.engine.cluster.identity.EngineIdGenerator;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.rpc.RpcOperation;
import org.apache.seatunnel.engine.server.rpc.WorkerRpcTransport;

import com.hazelcast.cluster.Address;

import java.util.Collection;

/**
 * Control-plane services the job coordinator uses while it runs.
 *
 * <p>{@link org.apache.seatunnel.engine.server.CoordinatorService} and the physical plan it drives
 * were written against a Hazelcast {@code NodeEngine}. They only need a small part of it: who is
 * alive, where the coordinator is, cluster-unique ids, the node's state stores, the task payload
 * codec and a way to reach a worker. Naming that part here lets the same job code run on the quorum
 * control plane, where the implementation is backed by worker membership and gRPC instead.
 *
 * <p>The Hazelcast plane also exposes engine services by name because it deploys tasks locally
 * through them. That lookup is the one capability a control plane may leave unsupported.
 */
@Experimental
public interface CoordinatorRuntime {

    /**
     * Answers whether an address is a live member that can be called.
     *
     * @param address member address
     * @return whether the member is alive
     */
    boolean isMember(Address address);

    /**
     * Returns the addresses of the live members.
     *
     * @return snapshot of live addresses
     */
    Collection<Address> members();

    /** @return the coordinator's own address */
    Address localAddress();

    /** @return cluster-unique id generator for tasks, checkpoints and slots */
    EngineIdGenerator idGenerator();

    /**
     * Returns the transport to workers.
     *
     * <p>It is {@code null} when worker calls go through the Hazelcast operation service, which is
     * always the case for the Hazelcast control plane.
     *
     * @return transport to workers, or {@code null}
     */
    WorkerRpcTransport workerRpcTransport();

    /**
     * Sends one operation to a worker and returns its decoded response.
     *
     * <p>An operation reaches the worker as an engine frame on the quorum plane and as its
     * Hazelcast envelope on the Hazelcast plane. Both paths run the same handler, so the caller
     * only sees the response.
     *
     * @param worker worker address
     * @param operation operation to send
     * @return future of the decoded response
     */
    java.util.concurrent.CompletableFuture<Object> callWorker(
            Address worker, RpcOperation operation);

    /** @return codec for the opaque task payloads carried by a deployment message */
    TaskPayloadSerializer taskPayloadSerializer();

    /** @return state stores of this node */
    EngineStateStores stateStores();

    /**
     * Looks up an engine service of this node by name.
     *
     * <p>Only the Hazelcast plane provides services; a control plane that does not returns {@code
     * null} and the caller must treat local deployment as unavailable.
     *
     * @param name service name
     * @param <T> service type
     * @return the service, or {@code null} when this plane has no local deployment
     */
    <T> T getService(String name);
}
