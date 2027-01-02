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

import com.sun.management.GarbageCollectorMXBean;
import com.sun.management.GcInfo;
import com.sun.management.OperatingSystemMXBean;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryType;
import java.lang.management.MemoryUsage;
import java.util.Collections;
import java.util.Comparator;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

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
                        "ST11557 managed=%s window=%d in=%d out=%d poll=%d ns=%d cpuNs=%d heapAfterGc=%d admissionMaxNs=%d admissionOver=%d%n",
                        MANAGED,
                        window,
                        input,
                        output,
                        managed,
                        end - start,
                        endCpu - cpu,
                        heapAfterGc(),
                        attemptValues(after, "SourceManagedAdmissionMaxNs").max().orElse(-1L),
                        attemptValues(after, "SourceManagedAdmissionBudgetExceededTotal").sum());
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

    /** Use a single GC event: per-pool collection usage may omit the old generation. */
    private static long heapAfterGc() {
        GcInfo latest =
                ManagementFactory.getPlatformMXBeans(GarbageCollectorMXBean.class).stream()
                        .map(GarbageCollectorMXBean::getLastGcInfo)
                        .filter(Objects::nonNull)
                        .max(Comparator.comparingLong(GcInfo::getEndTime))
                        .orElse(null);
        if (latest == null) {
            return -1L;
        }
        Map<String, MemoryUsage> after = latest.getMemoryUsageAfterGc();
        return ManagementFactory.getMemoryPoolMXBeans().stream()
                .filter(pool -> pool.getType() == MemoryType.HEAP)
                .map(pool -> after.get(pool.getName()))
                .mapToLong(MemoryUsage::getUsed)
                .sum();
    }

    private static LongStream attemptValues(JobMetrics metrics, String name) {
        return metrics.getMetrics().entrySet().stream()
                .filter(e -> e.getKey().startsWith(name + "#"))
                .flatMap(e -> e.getValue().stream())
                .mapToLong(m -> ((Number) m.value()).longValue());
    }

    private static long count(JobMetrics metrics, String name) {
        if (name.equals("SourceManagedPollRecords")) {
            return attemptValues(metrics, name).sum();
        }
        // Table counters duplicate the task totals.
        return metrics.getMetrics().getOrDefault(name, Collections.emptyList()).stream()
                .mapToLong(m -> ((Number) m.value()).longValue())
                .sum();
    }
}
