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

import org.apache.seatunnel.benchmark.process.JobProcessIpcFixture;
import org.apache.seatunnel.benchmark.process.JobProcessIpcFixture.CheckpointFormat;
import org.apache.seatunnel.benchmark.process.JobProcessIpcFixture.Payload;
import org.apache.seatunnel.benchmark.process.ProcessAdmissionFixture;

import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Threads;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobProcessBenchmarkTest {
    @Test
    void shouldMeasureAverageTimeWithTheStandardForkSettings() {
        for (Class<?> benchmark :
                List.of(JobProcessIpcBenchmark.class, ProcessAdmissionBenchmark.class)) {
            assertEquals(1, benchmark.getAnnotation(Threads.class).value());
            assertArrayEquals(
                    new Mode[] {Mode.AverageTime},
                    benchmark.getAnnotation(BenchmarkMode.class).value());
            assertEquals(
                    TimeUnit.NANOSECONDS, benchmark.getAnnotation(OutputTimeUnit.class).value());
            Fork fork = benchmark.getAnnotation(Fork.class);
            assertEquals(3, fork.value());
            assertArrayEquals(
                    SeaTunnelPipelineBenchmark.class.getAnnotation(Fork.class).jvmArgsAppend(),
                    fork.jvmArgsAppend());
        }
    }

    @Test
    void concurrentAcknowledgementsShareOneChannelAndReleaseTheWindow() throws Exception {
        JobProcessIpcBenchmark.Acknowledgements batch =
                new JobProcessIpcBenchmark.Acknowledgements();
        batch.segmentKiB = 32;
        batch.producers = 3;
        batch.totalMiB = 1;
        JobProcessIpcBenchmark benchmark = new JobProcessIpcBenchmark();
        batch.setUp();
        try {
            batch.prepare();
            long checksum = benchmark.concurrentTaskAcknowledgements(batch);
            assertEquals(checksum, benchmark.concurrentTaskAcknowledgements(batch));
            assertTrue(benchmark.leaseIdle(batch));
        } finally {
            batch.tearDown();
        }
    }

    @Test
    void admissionKeepsTheSameNumberOfJobsBetweenCalls() {
        ProcessAdmissionFixture fixture = new ProcessAdmissionFixture(3);
        for (int i = 0; i < 3; i++) {
            assertTrue(fixture.admitNewJob());
            assertTrue(fixture.reuseJob());
        }
    }

    @Test
    void roundTripsAndLeasesShareOnePeerAcrossRepeatedTransfers() throws Exception {
        for (CheckpointFormat format : CheckpointFormat.values()) {
            try (JobProcessIpcFixture ipc = new JobProcessIpcFixture(32, format)) {
                assertTrue(ipc.renewLease());
                Payload small = new Payload(1024, 1);
                assertEquals(ipc.roundTrip(small), ipc.nestedCall(small));
                assertThrows(IllegalArgumentException.class, () -> ipc.beginUpload(small));
                // Include a partial final block in the checksum comparison.
                int size = 1024 * 1024 + 17;
                Payload large = new Payload(size, 2, format);
                assertEquals(ipc.roundTrip(new Payload(size, 2)), ipc.checkpoint(large));
                for (int i = 0; i < 3; i++) {
                    ipc.beginUpload(large);
                    assertTrue(ipc.renewLease());
                    ipc.finishUpload(large);
                }
                assertTrue(ipc.renewLease());
                assertEquals(ipc.roundTrip(small), ipc.nestedCall(small));
            }
        }
    }
}
