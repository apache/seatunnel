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

package org.apache.seatunnel.engine.server.execution.gateway;

import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

/**
 * Sends task operations through the worker's existing member connection.
 *
 * <p>Return the original invocation future as a completion stage. A caller that joins the result
 * observes the same response and exceptions as a direct member invocation. No extra completion
 * thread or intermediate future is needed.
 */
public final class MemberTaskOperationGateway implements TaskOperationGateway {
    private final NodeEngine node;

    /** @param node the local worker's node engine, borrowed for the lifetime of the task */
    public MemberTaskOperationGateway(NodeEngine node) {
        this.node = node;
    }

    @Override
    public <R> InvocationFuture<R> sendToMaster(TracingOperation operation) {
        return NodeEngineUtil.sendOperationToMasterNode(node, operation);
    }

    @Override
    public <R> InvocationFuture<R> sendToMember(TracingOperation operation, Address member) {
        return NodeEngineUtil.sendOperationToMemberNode(node, operation, member);
    }
}
