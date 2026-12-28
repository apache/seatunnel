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

package org.apache.seatunnel.engine.cluster.serialization;

import org.apache.seatunnel.api.annotation.Experimental;

/**
 * Turns the task objects of a task group into opaque bytes and back.
 *
 * <p>A task group is deployed as a message that carries one payload per task. The bytes are an
 * implementation detail of the control plane: the Hazelcast plane keeps producing the exact bytes
 * it produced before, while the quorum plane uses Java serialization as described in the design,
 * and neither the deployment message nor the receiving executor has to know which one it holds.
 *
 * <p>Implementations must be thread-safe and must produce the same bytes for one plane on every
 * node. Deserialization may run with the job class loader installed as the thread context class
 * loader, because task classes are loaded from connector jars.
 */
@Experimental
public interface TaskPayloadSerializer {

    /**
     * Serializes one task object.
     *
     * @param payload task object
     * @return opaque bytes understood by the matching {@link #deserialize(byte[])}
     * @throws org.apache.seatunnel.engine.cluster.exception.ClusterException when the payload
     *     cannot be serialized
     */
    byte[] serialize(Object payload);

    /**
     * Reconstructs one task object.
     *
     * @param payload bytes produced by {@link #serialize(Object)}
     * @return task object
     * @throws org.apache.seatunnel.engine.cluster.exception.ClusterException when the payload
     *     cannot be deserialized
     */
    Object deserialize(byte[] payload);
}
