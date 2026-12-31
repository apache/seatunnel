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

package org.apache.seatunnel.benchmark;

import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;
import org.apache.seatunnel.resource.process.task.message.TaskMetricsReport;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

class ProcessTaskMetricsBenchmarkTest {
    @Test
    void finalReportContainsOneExecutionAndTheWorkerIncludesEveryGroup() throws Exception {
        ProcessTaskMetricsBenchmark benchmark = new ProcessTaskMetricsBenchmark();
        ProcessTaskMetricsBenchmark.TerminalGroup group =
                new ProcessTaskMetricsBenchmark.TerminalGroup();
        group.tasksPerGroup = 2;
        group.setUp();
        ProcessTaskMetricsBenchmark.WorkerSnapshot worker =
                new ProcessTaskMetricsBenchmark.WorkerSnapshot();
        worker.workerGroups = 3;
        worker.setUp();
        Map<TaskLocation, SeaTunnelMetricsContext> received = new HashMap<>();
        SeaTunnelServer server =
                new SeaTunnelServer(new SeaTunnelConfig()) {
                    @Override
                    public void updateMetrics(Map<TaskLocation, SeaTunnelMetricsContext> metrics) {
                        received.putAll(metrics);
                    }
                };
        ProcessTaskMetricsBenchmark.Serialization serialization =
                new ProcessTaskMetricsBenchmark.Serialization();
        serialization.setUp();
        try {
            TaskMetricsReport report = benchmark.terminalMetricsPayload(serialization, group);
            TaskGroupLocation first = new TaskGroupLocation(1L, 1, 1L);
            Assertions.assertEquals(Map.of(first, 1000L), report.getExecutions());
            Assertions.assertEquals(2, report.getMetrics().size());
            Assertions.assertEquals(report.getMetrics().keySet(), report.getNames().keySet());
            TaskLocation source = new TaskLocation(first, 0, 0);
            Assertions.assertEquals("SourceSeaTunnelTask", report.getNames().get(source));
            Assertions.assertEquals(
                    1000L,
                    report.getMetrics()
                            .get(source)
                            .counter(MetricNames.SOURCE_RECEIVED_COUNT)
                            .getCount());

            ReportMetricsOperation operation =
                    benchmark.workerMetricsOperation(serialization, worker);
            operation.setService(server);
            operation.run();
            Assertions.assertEquals(6, received.size());
            TaskLocation last = new TaskLocation(new TaskGroupLocation(1L, 1, 3L), 1, 2);
            Assertions.assertEquals(
                    3000L, received.get(last).counter(MetricNames.SINK_WRITE_COUNT).getCount());
        } finally {
            serialization.tearDown();
        }
    }
}
