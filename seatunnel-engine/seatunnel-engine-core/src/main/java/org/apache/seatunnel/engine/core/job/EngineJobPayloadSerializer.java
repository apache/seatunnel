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

package org.apache.seatunnel.engine.core.job;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.serialization.JavaTaskPayloadSerializer;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDagCodec;
import org.apache.seatunnel.engine.core.dag.logical.LogicalVertex;

import java.util.Objects;

/**
 * Payload codec of the quorum control plane.
 *
 * <p>The logical DAG and its vertices use the engine-owned {@link LogicalDagCodec}, whose connector
 * objects are still Java-serialized; every other payload, including task groups, uses plain Java
 * serialization. A payload that does not start with the DAG frame header is always treated as a
 * Java-serialized object, so both kinds of payload can share one serializer.
 */
@Experimental
public final class EngineJobPayloadSerializer implements TaskPayloadSerializer {

    private final TaskPayloadSerializer javaSerializer = new JavaTaskPayloadSerializer();
    private final LogicalDagCodec dagCodec = new LogicalDagCodec(javaSerializer);

    @Override
    public byte[] serialize(Object payload) {
        Objects.requireNonNull(payload, "payload");
        if (payload instanceof LogicalDag) {
            return dagCodec.encodeDag((LogicalDag) payload);
        }
        if (payload instanceof LogicalVertex) {
            return dagCodec.encodeVertex((LogicalVertex) payload);
        }
        return javaSerializer.serialize(payload);
    }

    @Override
    public Object deserialize(byte[] payload) {
        Objects.requireNonNull(payload, "payload");
        if (!LogicalDagCodec.isEncodedDag(payload)) {
            return javaSerializer.deserialize(payload);
        }
        if (LogicalDagCodec.isEncodedVertex(payload)) {
            return dagCodec.decodeVertex(payload);
        }
        return dagCodec.decodeDag(payload);
    }
}
