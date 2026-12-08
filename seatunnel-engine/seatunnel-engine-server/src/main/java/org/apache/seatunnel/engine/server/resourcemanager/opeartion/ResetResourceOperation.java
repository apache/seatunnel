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

import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.rpc.ResourceRpc;
import org.apache.seatunnel.engine.server.rpc.RpcOperation;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;

import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.operationservice.Operation;

public class ResetResourceOperation extends Operation
        implements IdentifiedDataSerializable, RpcOperation {
    public ResetResourceOperation() {}

    @Override
    public void run() throws Exception {
        SeaTunnelServer server = getService();
        ResourceRpc.decodeEmptyResponse(
                server.getRpcDispatcher()
                        .invoke(ResourceRpc.RESET_RESOURCE, ResourceRpc.encodeEmptyRequest()));
    }

    @Override
    public String getServiceName() {
        return SeaTunnelServer.SERVICE_NAME;
    }

    @Override
    public RpcMethod rpcMethod() {
        return ResourceRpc.RESET_RESOURCE;
    }

    @Override
    public byte[] encodeRequest() {
        return ResourceRpc.encodeEmptyRequest();
    }

    @Override
    public Object decodeResponse(byte[] payload) {
        ResourceRpc.decodeEmptyResponse(payload);
        return null;
    }

    @Override
    public int getFactoryId() {
        return ResourceDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return ResourceDataSerializerHook.RESET_RESOURCE_TYPE;
    }
}
