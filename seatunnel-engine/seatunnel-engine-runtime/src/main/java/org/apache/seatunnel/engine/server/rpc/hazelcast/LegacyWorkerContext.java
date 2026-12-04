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

package org.apache.seatunnel.engine.server.rpc.hazelcast;

import org.apache.seatunnel.engine.server.MemberBindings;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.logging.ILogger;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.util.concurrent.ExecutionException;

/** Member-specific methods invoked by 3.1.0 worker binaries. */
public abstract class LegacyWorkerContext {
    private final Task task;
    private final NodeEngineImpl nodeEngine;

    protected LegacyWorkerContext(Task task, NodeEngineImpl nodeEngine) {
        this.task = task;
        this.nodeEngine = nodeEngine;
    }

    private NodeEngineImpl member() {
        if (nodeEngine == null) {
            throw new UnsupportedOperationException("This worker uses a different task transport");
        }
        return nodeEngine;
    }
    /** Returns the running server's binding for contexts constructed through the legacy API. */
    protected final MemberBindings legacyMemberBindings() {
        SeaTunnelServer server = member().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getMemberBindings();
    }

    /**
     * Resolves the coordinator's current assignment for an enumerator or committer task.
     *
     * @param taskLocation task whose worker is required
     * @return the owning worker, or null if the group has no assignment
     * @throws InterruptedException if the lookup is interrupted
     * @throws ExecutionException if the coordinator lookup fails
     */
    public Address getTaskGroupAddress(TaskLocation taskLocation)
            throws InterruptedException, ExecutionException {
        return HazelcastTaskGroupQueries.address(member(), taskLocation);
    }

    public <E> InvocationFuture<E> sendToMaster(Operation operation) {
        return NodeEngineUtil.sendOperationToMasterNode(member(), operation);
    }

    public <E> InvocationFuture<E> sendToMember(Operation operation, Address memberID) {
        return NodeEngineUtil.sendOperationToMemberNode(member(), operation, memberID);
    }

    public ILogger getLogger() {
        return member().getLogger(task.getClass());
    }

    public HazelcastInstance getInstance() {
        return member().getHazelcastInstance();
    }
}
