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

package org.apache.seatunnel.engine.cluster.hazelcast;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;

import com.hazelcast.internal.serialization.SerializationService;
import com.hazelcast.internal.serialization.impl.HeapData;

import java.util.Objects;

/**
 * {@link TaskPayloadSerializer} backed by the Hazelcast serialization service.
 *
 * <p>The produced bytes are the payload of the {@code Data} the old code stored directly, so the
 * task deployment message stays binary compatible with existing nodes and stored state.
 */
@Experimental
public final class HazelcastTaskPayloadSerializer implements TaskPayloadSerializer {

    private final SerializationService serializationService;

    /**
     * Creates the codec for one Hazelcast member.
     *
     * @param serializationService serialization service of the member
     */
    public HazelcastTaskPayloadSerializer(SerializationService serializationService) {
        this.serializationService =
                Objects.requireNonNull(serializationService, "serializationService");
    }

    @Override
    public byte[] serialize(Object payload) {
        Objects.requireNonNull(payload, "payload");
        return serializationService.toData(payload).toByteArray();
    }

    @Override
    public Object deserialize(byte[] payload) {
        Objects.requireNonNull(payload, "payload");
        return serializationService.toObject(new HeapData(payload));
    }
}
