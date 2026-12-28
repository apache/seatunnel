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

package org.apache.seatunnel.engine.server.task.operation;

import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.rpc.RpcOperation;
import org.apache.seatunnel.engine.server.rpc.TaskRpc;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.cluster.Address;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class GetTaskGroupMetricsOperation extends Operation
        implements IdentifiedDataSerializable, RpcOperation {

    private List<TaskGroupLocation> taskGroupLocations;
    private RawJobMetrics response;

    public GetTaskGroupMetricsOperation() {}

    public GetTaskGroupMetricsOperation(List<TaskGroupLocation> taskGroupLocations) {
        this.taskGroupLocations = taskGroupLocations;
    }

    @Override
    public void run() {
        Address callerAddress = getCallerAddress();

        Address masterAddress = getNodeEngine().getMasterAddress();
        if (!callerAddress.equals(masterAddress)) {
            throw new IllegalStateException(
                    "Caller "
                            + callerAddress
                            + " cannot get taskGroupLocation metrics"
                            + taskGroupLocations.toString()
                            + " because it is not master. Master is: "
                            + masterAddress);
        }

        // The registry lookup lives in the metrics source so the quorum control plane can serve
        // the same handler from its own registry.
        SeaTunnelServer server = getService();
        response =
                TaskRpc.decodeRawJobMetricsResponse(
                        server.getRpcDispatcher()
                                .invoke(
                                        TaskRpc.COLLECT_TASK_GROUP_METRICS,
                                        TaskRpc.encodeCollectTaskGroupMetricsRequest(
                                                taskGroupLocations)));
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeInt(taskGroupLocations.size());
        for (TaskGroupLocation taskGroupLocation : taskGroupLocations) {
            out.writeObject(taskGroupLocation);
        }
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        int size = in.readInt();
        this.taskGroupLocations = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            taskGroupLocations.add(in.readObject());
        }
    }

    @Override
    public Object getResponse() {
        return response;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.GET_TASKGROUP_METRICS_OPERATION;
    }

    @Override
    public RpcMethod rpcMethod() {
        return TaskRpc.COLLECT_TASK_GROUP_METRICS;
    }

    @Override
    public byte[] encodeRequest() {
        return TaskRpc.encodeCollectTaskGroupMetricsRequest(taskGroupLocations);
    }

    @Override
    public Object decodeResponse(byte[] payload) {
        return TaskRpc.decodeRawJobMetricsResponse(payload);
    }
}
