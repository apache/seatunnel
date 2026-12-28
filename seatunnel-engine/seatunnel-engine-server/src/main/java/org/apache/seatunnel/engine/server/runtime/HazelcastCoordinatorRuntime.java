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
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastEngineIdGenerator;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastTaskPayloadSerializer;
import org.apache.seatunnel.engine.cluster.identity.EngineIdGenerator;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoresAccess;
import org.apache.seatunnel.engine.server.rpc.RpcOperation;
import org.apache.seatunnel.engine.server.rpc.WorkerRpcTransport;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.Collection;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * {@link CoordinatorRuntime} backed by a Hazelcast member.
 *
 * <p>Everything delegates to the node engine that the coordinator already owned; the class exists
 * so the job code stops naming the Hazelcast type directly. It is created once per coordinator and
 * holds no state of its own.
 */
@Experimental
public final class HazelcastCoordinatorRuntime implements CoordinatorRuntime {

    private final NodeEngine nodeEngine;

    /** Created on first use so that building a runtime does not require a Hazelcast instance. */
    private volatile TaskPayloadSerializer payloadSerializer;

    /** Created on first use so that building a runtime does not require a Hazelcast instance. */
    private volatile EngineIdGenerator idGenerator;

    /**
     * Creates the runtime of one Hazelcast coordinator.
     *
     * @param nodeEngine node engine of the member
     * @param server engine server of the member
     */
    public HazelcastCoordinatorRuntime(NodeEngine nodeEngine, SeaTunnelServer server) {
        this(nodeEngine, server.getTaskPayloadSerializer());
    }

    /**
     * Creates the runtime with the member's Hazelcast payload codec.
     *
     * @param nodeEngine node engine of the member
     */
    public HazelcastCoordinatorRuntime(NodeEngine nodeEngine) {
        this.nodeEngine = Objects.requireNonNull(nodeEngine, "nodeEngine");
    }

    /**
     * Creates the runtime with an explicit payload codec.
     *
     * @param nodeEngine node engine of the member
     * @param payloadSerializer codec of task and job payloads
     */
    public HazelcastCoordinatorRuntime(
            NodeEngine nodeEngine, TaskPayloadSerializer payloadSerializer) {
        this(nodeEngine);
        this.payloadSerializer = Objects.requireNonNull(payloadSerializer, "payloadSerializer");
    }

    @Override
    public boolean isMember(Address address) {
        return nodeEngine.getClusterService().getMember(address) != null;
    }

    @Override
    public Collection<Address> members() {
        return nodeEngine.getClusterService().getMembers().stream()
                .map(Member::getAddress)
                .collect(Collectors.toList());
    }

    @Override
    public Address localAddress() {
        return nodeEngine.getThisAddress();
    }

    @Override
    public EngineIdGenerator idGenerator() {
        EngineIdGenerator generator = idGenerator;
        if (generator == null) {
            synchronized (this) {
                generator = idGenerator;
                if (generator == null) {
                    generator = new HazelcastEngineIdGenerator(nodeEngine.getHazelcastInstance());
                    idGenerator = generator;
                }
            }
        }
        return generator;
    }

    @Override
    public WorkerRpcTransport workerRpcTransport() {
        return null;
    }

    @Override
    public java.util.concurrent.CompletableFuture<Object> callWorker(
            Address worker, RpcOperation operation) {
        if (!(operation instanceof Operation)) {
            throw new ClusterUnavailableException(
                    "Operation "
                            + operation.rpcMethod().qualifiedName()
                            + " has no Hazelcast envelope, so the Hazelcast control plane cannot send"
                            + " it");
        }
        return NodeEngineUtil.sendOperationToMemberNode(nodeEngine, (Operation) operation, worker);
    }

    @Override
    public TaskPayloadSerializer taskPayloadSerializer() {
        TaskPayloadSerializer serializer = payloadSerializer;
        if (serializer == null) {
            synchronized (this) {
                serializer = payloadSerializer;
                if (serializer == null) {
                    serializer =
                            new HazelcastTaskPayloadSerializer(
                                    nodeEngine.getSerializationService());
                    payloadSerializer = serializer;
                }
            }
        }
        return serializer;
    }

    @Override
    public EngineStateStores stateStores() {
        return EngineStateStoresAccess.fromNodeEngine(nodeEngine);
    }

    @Override
    public <T> T getService(String name) {
        return nodeEngine.getService(name);
    }
}
