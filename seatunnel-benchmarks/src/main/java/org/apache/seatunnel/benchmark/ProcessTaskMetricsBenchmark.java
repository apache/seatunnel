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
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcRequest;
import org.apache.seatunnel.resource.process.task.TaskCommands;
import org.apache.seatunnel.resource.process.task.message.TaskMetricsReport;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.CommandLineOptionException;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import com.hazelcast.internal.nio.BufferObjectDataInput;
import com.hazelcast.internal.nio.BufferObjectDataOutput;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Measures the two payload codecs used when a task group finishes. The executor sends one group to
 * its parent. The worker reports all local groups to the master. Transport, sampling and
 * persistence are outside the measurement.
 */
@Threads(1)
@Fork(
        value = 3,
        jvmArgsAppend = {
            "-Xms4g",
            "-Xmx4g",
            "-XX:+UseG1GC",
            "-XX:+AlwaysPreTouch",
            "-XX:+DisableExplicitGC",
            "-XX:ActiveProcessorCount=4",
            "-Djava.net.preferIPv4Stack=true"
        })
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class ProcessTaskMetricsBenchmark extends BenchmarkBase {

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(ProcessTaskMetricsBenchmark.class.getCanonicalName())
                        .build();

        new Runner(options).run();
    }

    @Benchmark
    public TaskMetricsReport terminalMetricsPayload(
            Serialization serialization, TerminalGroup group) throws IOException {
        InternalSerializationService serializer = serialization.service;
        try (BufferObjectDataOutput output = serializer.createObjectDataOutput()) {
            new IpcRequest<>(1L, TaskCommands.FINAL_METRICS, group.report).writeTo(output);
            BufferObjectDataInput input = serializer.createObjectDataInput(output.toByteArray());
            return TaskCommands.FINAL_METRICS.decode(input);
        }
    }

    @Benchmark
    public ReportMetricsOperation workerMetricsOperation(
            Serialization serialization, WorkerSnapshot worker) {
        InternalSerializationService serializer = serialization.service;
        return serializer.toObject(serializer.toData(new ReportMetricsOperation(worker.metrics)));
    }

    @State(Scope.Thread)
    public static class Serialization {
        private InternalSerializationService service;

        @Setup(Level.Trial)
        public void setUp() {
            service = new DefaultSerializationServiceBuilder().build();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            service.dispose();
        }
    }

    @State(Scope.Thread)
    public static class TerminalGroup {
        @Param({"1", "2", "8"})
        int tasksPerGroup;

        private TaskMetricsReport report;

        @Setup(Level.Trial)
        public void setUp() {
            report = snapshot(1, tasksPerGroup);
        }
    }

    @State(Scope.Thread)
    public static class WorkerSnapshot {
        @Param({"1", "64", "512"})
        int workerGroups;

        private Map<TaskLocation, SeaTunnelMetricsContext> metrics;

        @Setup(Level.Trial)
        public void setUp() {
            metrics = snapshot(workerGroups, 2).getMetrics();
        }
    }

    private static TaskMetricsReport snapshot(int groups, int tasks) {
        TaskMetricsReport report = TaskMetricsReport.empty();
        for (int i = 0; i < groups; i++) {
            TaskGroupLocation group = new TaskGroupLocation(1L, 1, i + 1L);
            report.getExecutions().put(group, 1000L + i);
            for (int task = 0; task < tasks; task++) {
                TaskLocation location = new TaskLocation(group, task, i);
                SeaTunnelMetricsContext metrics = new SeaTunnelMetricsContext();
                long rows = (i + 1L) * 1000;
                if (task == 0) {
                    report.getNames().put(location, "SourceSeaTunnelTask");
                    metrics.counter(MetricNames.SOURCE_RECEIVED_COUNT).set(rows);
                    metrics.counter(MetricNames.SOURCE_RECEIVED_BYTES).set(rows * 64);
                    metrics.counter(MetricNames.SOURCE_READ_NANOS).set(rows * 100);
                } else {
                    report.getNames().put(location, "SinkSeaTunnelTask");
                    metrics.counter(MetricNames.SINK_WRITE_COUNT).set(rows);
                    metrics.counter(MetricNames.SINK_WRITE_BYTES).set(rows * 64);
                    metrics.counter(MetricNames.SINK_WRITE_NANOS).set(rows * 120);
                }
                report.getMetrics().put(location, metrics);
            }
        }
        return report;
    }
}
