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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.source.event.ReaderOpenEvent;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class QuorumCoordinatorReporterTest {

    @Test
    void retriesTaskStatusUntilTheCoordinatorAcceptsIt() {
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<RpcMethod> method = new AtomicReference<>();
        AtomicReference<byte[]> payload = new AtomicReference<>();
        QuorumCoordinatorReporter reporter =
                new QuorumCoordinatorReporter(
                        (invoked, request) -> {
                            method.set(invoked);
                            payload.set(request);
                            if (calls.incrementAndGet() < 3) {
                                throw new ClusterUnavailableException("coordinator is busy");
                            }
                            return new byte[0];
                        },
                        () -> true);

        TaskGroupLocation location = new TaskGroupLocation(1L, 2, 3L);
        reporter.reportTaskStatus(
                location, new TaskExecutionState(location, ExecutionState.FAILED));

        Assertions.assertEquals(3, calls.get());
        Assertions.assertEquals(TaskRpc.TASK_STATUS_UPDATE, method.get());
        TaskRpc.TaskStatusUpdateRequest decoded =
                TaskRpc.decodeTaskStatusUpdateRequest(payload.get());
        Assertions.assertEquals(location, decoded.getState().getTaskGroupLocation());
        Assertions.assertEquals(ExecutionState.FAILED, decoded.getState().getExecutionState());
    }

    @Test
    void stopsRetryingWhenTheNodeStops() {
        AtomicInteger calls = new AtomicInteger();
        QuorumCoordinatorReporter reporter =
                new QuorumCoordinatorReporter(
                        (invoked, request) -> {
                            calls.incrementAndGet();
                            throw new ClusterUnavailableException("not reachable");
                        },
                        () -> false);

        reporter.reportTaskStatus(
                new TaskGroupLocation(1L, 2, 3L),
                new TaskExecutionState(new TaskGroupLocation(1L, 2, 3L), ExecutionState.RUNNING));

        Assertions.assertEquals(0, calls.get());
    }

    @Test
    void reportsMetricsWithTheCoordinatorFrame() {
        AtomicReference<RpcMethod> method = new AtomicReference<>();
        AtomicReference<byte[]> payload = new AtomicReference<>();
        QuorumCoordinatorReporter reporter =
                new QuorumCoordinatorReporter(
                        (invoked, request) -> {
                            method.set(invoked);
                            payload.set(request);
                            return new byte[0];
                        },
                        () -> true);
        Map<TaskLocation, SeaTunnelMetricsContext> metrics = new HashMap<>();
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 1, 2L), 3L, 0);
        metrics.put(location, new SeaTunnelMetricsContext());

        reporter.reportMetrics(metrics);

        Assertions.assertEquals(CoordinatorRpc.REPORT_METRICS, method.get());
        Map<TaskLocation, SeaTunnelMetricsContext> decoded =
                CoordinatorRpc.decodeMetricsSnapshotRequest(payload.get());
        Assertions.assertEquals(Collections.singleton(location), decoded.keySet());
    }

    @Test
    void reportsJobEventsWithTheCoordinatorFrame() {
        AtomicReference<RpcMethod> method = new AtomicReference<>();
        AtomicReference<byte[]> payload = new AtomicReference<>();
        QuorumCoordinatorReporter reporter =
                new QuorumCoordinatorReporter(
                        (invoked, request) -> {
                            method.set(invoked);
                            payload.set(request);
                            return new byte[0];
                        },
                        () -> true);

        reporter.reportEvent(new ReaderOpenEvent());

        Assertions.assertEquals(CoordinatorRpc.REPORT_JOB_EVENTS, method.get());
        Assertions.assertEquals(1, CoordinatorRpc.decodeJobEventsRequest(payload.get()).size());
    }

    @Test
    void aFailedJobEventReportDoesNotPropagate() {
        QuorumCoordinatorReporter reporter =
                new QuorumCoordinatorReporter(
                        (invoked, request) -> {
                            throw new ClusterUnavailableException("not reachable");
                        },
                        () -> true);

        Assertions.assertDoesNotThrow(() -> reporter.reportEvent(new ReaderOpenEvent()));
    }

    @Test
    void anEmptyMetricsSampleIsNotSent() {
        AtomicInteger calls = new AtomicInteger();
        QuorumCoordinatorReporter reporter =
                new QuorumCoordinatorReporter(
                        (invoked, request) -> {
                            calls.incrementAndGet();
                            return new byte[0];
                        },
                        () -> true);

        reporter.reportMetrics(Collections.emptyMap());

        Assertions.assertEquals(0, calls.get());
    }
}
