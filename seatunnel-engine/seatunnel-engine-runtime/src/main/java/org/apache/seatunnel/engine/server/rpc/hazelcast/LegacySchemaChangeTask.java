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

import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeAfterCheckpointOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeBeforeCheckpointOperation;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

/** Retains the 3.1.0 task methods whose return descriptor is a Hazelcast invocation future. */
public interface LegacySchemaChangeTask {
    TaskExecutionContext getExecutionContext();

    TaskLocation getTaskLocation();

    default InvocationFuture<Object> triggerSchemaChangeBeforeCheckpoint() {
        return getExecutionContext()
                .sendToMaster(new TriggerSchemaChangeBeforeCheckpointOperation(getTaskLocation()));
    }

    default InvocationFuture<Object> triggerSchemaChangeAfterCheckpoint() {
        return getExecutionContext()
                .sendToMaster(new TriggerSchemaChangeAfterCheckpointOperation(getTaskLocation()));
    }
}
