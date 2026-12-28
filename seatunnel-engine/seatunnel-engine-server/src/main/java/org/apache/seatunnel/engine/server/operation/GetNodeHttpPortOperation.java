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

package org.apache.seatunnel.engine.server.operation;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.rpc.CoordinatorRpc;
import org.apache.seatunnel.engine.server.serializable.ClientToServerOperationDataSerializerHook;

import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.AllowedDuringPassiveState;
import com.hazelcast.spi.impl.operationservice.Operation;

/**
 * Returns the REST HTTP port bound by this member, with a configured-port fallback before startup.
 */
public class GetNodeHttpPortOperation extends Operation
        implements IdentifiedDataSerializable, AllowedDuringPassiveState {

    private int response;

    @Override
    public void run() {
        SeaTunnelServer service = getService();
        response =
                CoordinatorRpc.decodeNodeHttpPortResponse(
                        service.getRpcDispatcher()
                                .invoke(
                                        CoordinatorRpc.NODE_HTTP_PORT,
                                        CoordinatorRpc.encodeNodeHttpPortRequest()));
    }

    @Override
    public Object getResponse() {
        return response;
    }

    @Override
    public int getFactoryId() {
        return ClientToServerOperationDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return ClientToServerOperationDataSerializerHook.GET_NODE_HTTP_PORT_OPERATION;
    }
}
