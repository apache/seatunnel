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

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.metrics.JobMetricsCollector;
import org.apache.seatunnel.engine.server.metrics.archive.TerminalMetricsSummary;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.cluster.Address;
import com.hazelcast.logging.ILogger;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class GetTaskGroupMetricsOperation extends Operation implements IdentifiedDataSerializable {

    private List<TaskGroupLocation> taskGroupLocations;
    private Object response;
    /** Only the terminal history path requires execution ownership. */
    private String expectedRun;

    public GetTaskGroupMetricsOperation() {}

    public GetTaskGroupMetricsOperation(List<TaskGroupLocation> taskGroupLocations) {
        this(taskGroupLocations, null);
    }

    /** Reject stale worker contexts when collecting observations for a terminal projection. */
    public GetTaskGroupMetricsOperation(
            List<TaskGroupLocation> taskGroupLocations, String expectedRun) {
        this.taskGroupLocations = taskGroupLocations;
        this.expectedRun = expectedRun;
    }

    @Override
    public void run() {
        ILogger logger = getLogger();

        Address callerAddress = getCallerAddress();

        NodeEngineImpl nodeEngine = (NodeEngineImpl) getNodeEngine();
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

        if (expectedRun != null) {
            SeaTunnelServer server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            TaskExecutionService service = server.getTaskExecutionService();
            Map<TaskGroupLocation, TerminalMetricsSummary> observations = new HashMap<>();
            for (TaskGroupLocation location : taskGroupLocations) {
                TerminalMetricsSummary observed = service.observeRunMetrics(location, expectedRun);
                if (observed != null) {
                    observations.put(location, observed);
                }
            }
            response = observations;
            return;
        }
        JobMetricsCollector metricsRenderer =
                new JobMetricsCollector(taskGroupLocations, nodeEngine.getLocalMember(), logger);
        nodeEngine.getMetricsRegistry().collect(metricsRenderer);
        response = metricsRenderer.getMetrics();
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeString(expectedRun);
        out.writeInt(taskGroupLocations.size());
        for (TaskGroupLocation taskGroupLocation : taskGroupLocations) {
            out.writeObject(taskGroupLocation);
        }
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        expectedRun = in.readString();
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
}
