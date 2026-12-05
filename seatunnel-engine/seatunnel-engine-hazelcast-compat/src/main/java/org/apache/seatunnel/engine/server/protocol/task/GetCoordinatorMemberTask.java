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

package org.apache.seatunnel.engine.server.protocol.task;

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetCoordinatorMemberCodec;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.client.impl.protocol.ClientMessage;
import com.hazelcast.client.impl.protocol.task.AbstractCallableMessageTask;
import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.nio.Connection;

import java.security.Permission;

/** Returns this member's latest coordinator observation, including an empty election interval. */
final class GetCoordinatorMemberTask extends AbstractCallableMessageTask<Void> {
    GetCoordinatorMemberTask(ClientMessage request, Node node, Connection connection) {
        super(request, node, connection);
    }

    @Override
    protected String call() {
        Address address = NodeEngineUtil.coordinatorAddress(nodeEngine);
        Member coordinator =
                address == null ? null : nodeEngine.getClusterService().getMember(address);
        return coordinator == null ? "" : coordinator.getUuid().toString();
    }

    @Override
    protected Void decodeClientMessage(ClientMessage request) {
        return null;
    }

    @Override
    protected ClientMessage encodeResponse(Object response) {
        return SeaTunnelGetCoordinatorMemberCodec.encodeResponse((String) response);
    }

    @Override
    public String getMethodName() {
        return "getCoordinatorMember";
    }

    @Override
    public String getServiceName() {
        return Constant.SEATUNNEL_SERVICE_NAME;
    }

    @Override
    public String getDistributedObjectName() {
        return null;
    }

    @Override
    public Permission getRequiredPermission() {
        return null;
    }

    @Override
    public Object[] getParameters() {
        return new Object[0];
    }
}
