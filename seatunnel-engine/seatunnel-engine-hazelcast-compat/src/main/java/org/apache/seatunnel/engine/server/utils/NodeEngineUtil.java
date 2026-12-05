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

package org.apache.seatunnel.engine.server.utils;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.server.EngineMember;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.exception.RetryableHazelcastException;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

public class NodeEngineUtil {

    private NodeEngineUtil() {}

    /**
     * Reads the selected engine election once. Startup and leadership handoff may have no owner.
     */
    public static Address coordinatorAddress(NodeEngine node) {
        EngineMember member = node.getService(EngineMember.SERVICE_NAME);
        ZetaClusterBackend cluster = member == null ? null : member.getClusterBackend();
        MemberEndpoint endpoint = cluster == null ? null : cluster.coordinatorEndpoint();
        return endpoint == null ? null : HazelcastMemberEndpoints.toAddress(endpoint);
    }

    /**
     * Returns the engine coordinator for this invocation or requests the normal transport retry.
     */
    public static Address requireCoordinator(NodeEngine node) {
        Address address = coordinatorAddress(node);
        if (address == null) {
            throw new RetryableHazelcastException("SeaTunnel coordinator not yet known");
        }
        return address;
    }

    public static <E> InvocationFuture<E> sendOperationToMasterNode(
            NodeEngine nodeEngine, Operation operation) {
        return sendOperationToMemberNode(nodeEngine, operation, requireCoordinator(nodeEngine));
    }

    public static <E> InvocationFuture<E> sendOperationToMemberNode(
            NodeEngine nodeEngine, Operation operation, Address memberAddress) {
        InvocationBuilder invocationBuilder =
                nodeEngine
                        .getOperationService()
                        .createInvocationBuilder(
                                Constant.SEATUNNEL_SERVICE_NAME, operation, memberAddress)
                        .setAsync();
        return invocationBuilder.invoke();
    }
}
