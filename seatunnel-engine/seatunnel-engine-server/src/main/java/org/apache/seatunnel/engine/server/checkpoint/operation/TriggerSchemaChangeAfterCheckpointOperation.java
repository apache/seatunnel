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

package org.apache.seatunnel.engine.server.checkpoint.operation;

import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.rpc.CheckpointRpc;
import org.apache.seatunnel.engine.server.rpc.RpcOperation;
import org.apache.seatunnel.engine.server.serializable.CheckpointDataSerializerHook;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;

@Slf4j
@Getter
@AllArgsConstructor
@NoArgsConstructor
public class TriggerSchemaChangeAfterCheckpointOperation extends TracingOperation
        implements IdentifiedDataSerializable, RpcOperation {

    private TaskLocation taskLocation;

    @Override
    public int getFactoryId() {
        return CheckpointDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return CheckpointDataSerializerHook.TRIGGER_SCHEMA_CHANGE_AFTER_CHECKPOINT_OPERATOR;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeObject(taskLocation);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        taskLocation = in.readObject();
    }

    @Override
    public RpcMethod rpcMethod() {
        return CheckpointRpc.SCHEMA_CHANGE_AFTER;
    }

    @Override
    public byte[] encodeRequest() {
        return CheckpointRpc.encodeTaskLocationRequest(taskLocation);
    }

    @Override
    public Object decodeResponse(byte[] payload) {
        CheckpointRpc.decodeEmptyResponse(payload);
        return null;
    }

    @Override
    public void runInternal() {
        SeaTunnelServer server = getService();
        log.debug("call TriggerSchemaChangeAfterCheckpointOperation start {}", taskLocation);
        decodeResponse(server.getRpcDispatcher().invoke(rpcMethod(), encodeRequest()));
        log.debug("call TriggerSchemaChangeAfterCheckpointOperation finished {}", taskLocation);
    }
}
