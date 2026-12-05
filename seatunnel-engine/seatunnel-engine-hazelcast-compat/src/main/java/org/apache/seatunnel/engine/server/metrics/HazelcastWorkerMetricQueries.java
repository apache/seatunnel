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

package org.apache.seatunnel.engine.server.metrics;

import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.hazelcast.compat.V31MetricSamples;
import org.apache.seatunnel.engine.protocol.MetricSample;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.task.operation.GetMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupMetricsOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.List;
import java.util.Set;
import java.util.concurrent.Future;

/** Invokes the worker operations and decodes the compressed format used by SeaTunnel 3.1.0. */
public final class HazelcastWorkerMetricQueries implements WorkerMetricQueries {
    private final NodeEngineImpl nodeEngine;

    public HazelcastWorkerMetricQueries(NodeEngineImpl nodeEngine) {
        this.nodeEngine = nodeEngine;
    }

    @Override
    public Future<RawJobMetrics> jobs(
            MemberEndpoint worker, Set<Long> jobIds, String[] metricPrefixes) {
        return request(worker, new GetMetricsOperation(jobIds, metricPrefixes));
    }

    @Override
    public Future<RawJobMetrics> taskGroups(
            MemberEndpoint worker, List<TaskGroupLocation> locations) {
        return request(worker, new GetTaskGroupMetricsOperation(locations));
    }

    private Future<RawJobMetrics> request(MemberEndpoint worker, Operation operation) {
        if (worker == null) {
            return CompletableFuture.completedFuture(null);
        }
        Address address = Address.createUnresolvedAddress(worker.getHost(), worker.getPort());
        if (nodeEngine.getClusterService().getMember(address) == null) {
            return CompletableFuture.completedFuture(null);
        }
        return NodeEngineUtil.sendOperationToMemberNode(nodeEngine, operation, address);
    }

    @Override
    public void read(byte[] encoded, MetricSample.Receiver receiver) {
        V31MetricSamples.read(encoded, receiver);
    }
}
