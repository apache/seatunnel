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

package org.apache.seatunnel.engine.server.rpc.hazelcast;

import org.apache.seatunnel.engine.rpc.SchemaChangeGateway;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.rpc.WorkerTaskGateway;

import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

/** Preserves the 3.1.0 method descriptors that return a native Hazelcast invocation future. */
public interface LegacySchemaChangeTask {
    /** Identifies the task requesting a schema-change checkpoint. */
    TaskLocation getTaskLocation();

    /** Returns the transport used to request the schema-change barriers. */
    SchemaChangeGateway<TaskLocation> getWorkerTaskGateway();

    /** Schema RPC transport with the invocation future type required by the 3.1.0 API. */
    interface Transport extends SchemaChangeGateway<TaskLocation> {
        /** {@inheritDoc} */
        @Override
        InvocationFuture<Object> schemaChangeBeforeCheckpoint(TaskLocation task);

        /** {@inheritDoc} */
        @Override
        InvocationFuture<Object> schemaChangeAfterCheckpoint(TaskLocation task);
    }

    /**
     * Requests the barrier preceding a schema change and returns the released invocation future.
     */
    default InvocationFuture<Object> triggerSchemaChangeBeforeCheckpoint() {
        return legacyTransport(getWorkerTaskGateway())
                .schemaChangeBeforeCheckpoint(getTaskLocation());
    }

    /**
     * Requests the barrier following a schema change and returns the released invocation future.
     */
    default InvocationFuture<Object> triggerSchemaChangeAfterCheckpoint() {
        return legacyTransport(getWorkerTaskGateway())
                .schemaChangeAfterCheckpoint(getTaskLocation());
    }

    /**
     * Adapts the configured gateway to the released invocation API.
     *
     * @throws UnsupportedOperationException if the transport cannot supply released invocation
     *     futures
     */
    static Transport legacyTransport(SchemaChangeGateway<TaskLocation> gateway) {
        if (gateway instanceof WorkerTaskGateway) {
            Transport released =
                    NegotiatedWorkerGateways.releasedSchemaApi((WorkerTaskGateway) gateway);
            if (released != null) {
                return released;
            }
        }
        if (!(gateway instanceof Transport)) {
            throw new UnsupportedOperationException(
                    "The legacy schema API requires Hazelcast invocation futures");
        }
        return (Transport) gateway;
    }
}
