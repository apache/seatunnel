/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.server.serializable;

import org.apache.seatunnel.engine.server.resourcemanager.opeartion.GetWorkerResourcesOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;

import org.junit.jupiter.api.Test;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class ResourceDataSerializerHookTest {

    @Test
    void legacySlotRequestsKeepTheirWireType() {
        InternalSerializationService service = new DefaultSerializationServiceBuilder().build();
        try {
            RequestSlotOperation legacy = new RequestSlotOperation(11L, new ResourceProfile());
            assertEquals(2, legacy.getClassId());
            RequestSlotOperation decoded = service.toObject(service.toData(legacy));
            assertEquals(RequestSlotOperation.class, decoded.getClass());
        } finally {
            service.dispose();
        }
    }

    @Test
    void shouldRegisterGetWorkerResourcesOperation() {
        IdentifiedDataSerializable serializable =
                new ResourceDataSerializerHook()
                        .createFactory()
                        .create(ResourceDataSerializerHook.GET_WORKER_RESOURCES_TYPE);

        assertInstanceOf(GetWorkerResourcesOperation.class, serializable);
    }
}
