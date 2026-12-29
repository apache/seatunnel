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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import com.sun.management.OperatingSystemMXBean;

import java.lang.management.ManagementFactory;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Manual paired run: use a fresh JVM with -Dsource.benchmark=legacy or managed. */
@EnabledIfSystemProperty(named = "source.benchmark", matches = "legacy|managed")
class SourceRuntimePerformanceTest
        extends AbstractSeaTunnelServerTest<SourceRuntimePerformanceTest> {
    private static final boolean MANAGED = "managed".equals(System.getProperty("source.benchmark"));
    private static final long JOB = 11557001L;
    private int pollMaxRecords;

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig config = super.loadSeaTunnelConfig();
        config.getEngineConfig().setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        config.getEngineConfig().getManagedSourceRuntimeConfig().setEnabled(MANAGED);
        pollMaxRecords =
                config.getEngineConfig().getManagedSourceRuntimeConfig().getPollMaxRecords();
        return config;
    }

    @Test
    void measureSteadyState() throws Exception {
        OperatingSystemMXBean os =
                (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        startJob(JOB, "managed_source_performance.conf", false);
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (count(metrics(), "SinkWriteCount") == 0) {
                assertTrue(
                        System.nanoTime() < deadline,
                        () -> "No output: " + server.getCoordinatorService().getJobStatus(JOB));
                Thread.sleep(250);
            }
            Thread.sleep(10000);
            JobMetrics before = metrics();
            int readers = before.getMetrics().get("SourceReceivedCount").size();
            assertEquals(3, readers, before::toString);
            long start = System.nanoTime();
            long cpu = os.getProcessCpuTime();
            for (int window = 0; window < 10; window++) {
                Thread.sleep(6000);
                JobMetrics after = metrics();
                long end = System.nanoTime();
                long endCpu = os.getProcessCpuTime();
                long output = count(after, "SinkWriteCount") - count(before, "SinkWriteCount");
                long input =
                        count(after, "SourceReceivedCount") - count(before, "SourceReceivedCount");
                long managed =
                        count(after, "SourceManagedPollRecords")
                                - count(before, "SourceManagedPollRecords");
                assertTrue(input > 0 && output > 0, after::toString);
                assertEquals(MANAGED, managed > 0, after::toString);
                if (MANAGED) {
                    // Each reader can have an unpublished turn at either window boundary.
                    assertTrue(
                            Math.abs(input - managed) <= 2L * readers * pollMaxRecords,
                            after::toString);
                }
                System.out.printf(
                        "ST11557 managed=%s window=%d in=%d out=%d poll=%d ns=%d cpuNs=%d%n",
                        MANAGED, window, input, output, managed, end - start, endCpu - cpu);
                before = after;
                start = end;
                cpu = endCpu;
            }
        } finally {
            server.getCoordinatorService().cancelJob(JOB).join();
            server.getCoordinatorService().waitForJobComplete(JOB).get(30, TimeUnit.SECONDS);
        }
    }

    private JobMetrics metrics() {
        return server.getCoordinatorService().getJobMetrics(JOB);
    }

    private static long count(JobMetrics metrics, String name) {
        return metrics.getMetrics().entrySet().stream()
                // Table counters duplicate the task totals; only managed polls carry an attempt
                // suffix.
                .filter(
                        e ->
                                name.equals("SourceManagedPollRecords")
                                        ? e.getKey().startsWith(name + "#")
                                        : e.getKey().equals(name))
                .flatMap(e -> e.getValue().stream())
                .mapToLong(m -> ((Number) m.value()).longValue())
                .sum();
    }
}
