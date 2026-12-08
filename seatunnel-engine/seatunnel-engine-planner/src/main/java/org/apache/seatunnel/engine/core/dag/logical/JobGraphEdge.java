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

package org.apache.seatunnel.engine.core.dag.logical;

import lombok.Data;

import java.io.Serializable;

/** A directed graph edge identified by its input and target vertex IDs. */
@Data
public class JobGraphEdge<V extends JobGraphVertex> implements Serializable {
    private static final long serialVersionUID = 1L;

    /** The input vertex connected to this edge. */
    private V inputVertex;

    /** The target vertex connected to this edge. */
    private V targetVertex;

    private Long inputVertexId;

    private Long targetVertexId;

    public JobGraphEdge() {}

    public JobGraphEdge(Long inputVertexId, Long targetVertexId) {
        this.inputVertexId = inputVertexId;
        this.targetVertexId = targetVertexId;
    }

    public JobGraphEdge(V inputVertex, V targetVertex) {
        this.inputVertexId = inputVertex.getVertexId();
        this.targetVertexId = targetVertex.getVertexId();
    }
}
