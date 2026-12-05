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
import org.apache.seatunnel.engine.server.resourcemanager.resource.OverviewInfo;
import org.apache.seatunnel.engine.server.serializable.LegacyResourceTypeIds;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;
import java.util.Map;

public class GetOverviewOperation extends Operation implements IdentifiedDataSerializable {

    private OverviewInfo overviewInfo;
    private Map<String, String> tags;

    public GetOverviewOperation() {}

    public GetOverviewOperation(Map<String, String> tags) {
        this.tags = tags;
    }

    @Override
    public void run() throws Exception {
        SeaTunnelServer server = getService();
        overviewInfo = getOverviewInfo(server, getNodeEngine(), tags);
    }

    @Override
    public Object getResponse() {
        return overviewInfo;
    }

    @Override
    public int getFactoryId() {
        return LegacyResourceTypeIds.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return LegacyResourceTypeIds.REQUEST_SLOT_INFO_TYPE;
    }

    @Override
    public String getServiceName() {
        return SeaTunnelServer.SERVICE_NAME;
    }

    public static OverviewInfo getOverviewInfo(
            SeaTunnelServer server, NodeEngine nodeEngine, Map<String, String> tags) {
        return server.getCoordinatorService().getOverviewInfo(tags);
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeObject(tags);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        tags = in.readObject();
    }
}
