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

import org.apache.seatunnel.benchmark.process.ProcessWorkerFixture;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotService;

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

import java.util.concurrent.TimeUnit;

/** One batch of local worker slot requests, including the worker snapshot in every reply. */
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
public class ProcessSlotGrantBenchmark extends BenchmarkBase {

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(ProcessSlotGrantBenchmark.class.getCanonicalName())
                        .build();

        new Runner(options).run();
    }

    public enum Scenario {
        GRANT,
        REPLAY,
        ROLLBACK
    }

    @Benchmark
    public SlotProfile[] requestSlotBatch(GrantBatch state) {
        return state.requestSlotBatch();
    }

    @State(Scope.Thread)
    public static class GrantBatch {
        @Param({"16", "64", "256"})
        int batchSize;

        @Param Scenario scenario;

        private final ProcessWorkerFixture worker = new ProcessWorkerFixture();
        private final ResourceProfile request = new ResourceProfile();
        private SlotService slots;
        private SlotProfile[] original;
        private SlotProfile[] replies;
        private String[] sequences;
        private long jobId;
        private long rejected;

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            if (batchSize < 1) {
                throw new IllegalArgumentException("At least one request is required");
            }
            // Leave a physical slot free so every refusal exercises process admission and rollback.
            worker.start(batchSize + 1, 1);
            slots = worker.slots();
            jobId = scenario == Scenario.ROLLBACK ? 2L : 1L;
            if (scenario != Scenario.GRANT) {
                original = worker.reserve(batchSize);
            }
            replies = new SlotProfile[batchSize];
            sequences = new String[batchSize];
            for (int i = 0; i < batchSize; i++) {
                sequences[i] =
                        scenario == Scenario.REPLAY
                                ? original[i].getSequence()
                                : worker.newSequence();
            }
        }

        private SlotProfile[] requestSlotBatch() {
            for (int i = 0; i < batchSize; i++) {
                replies[i] = slots.requestSlot(jobId, request, sequences[i], 128).getSlotProfile();
            }
            return replies;
        }

        @TearDown(Level.Invocation)
        public void verifyAndReset() {
            WorkerProfile snapshot = slots.getWorkerProfile();
            if (scenario == Scenario.ROLLBACK) {
                rejected += batchSize;
            }
            if (snapshot.getAssignedSlots().length != batchSize
                    || snapshot.getUnassignedSlots().length != 1
                    || Long.parseLong(snapshot.processSummary().get("rejected")) != rejected) {
                throw new IllegalStateException("Unexpected assignment or rejection count");
            }
            for (int i = 0; i < batchSize; i++) {
                SlotProfile grant = replies[i];
                if (scenario == Scenario.ROLLBACK) {
                    if (grant != null) {
                        throw new IllegalStateException("Exceeded the one-process limit");
                    }
                } else if (grant == null
                        || grant.getOwnerJobID() != jobId
                        || !sequences[i].equals(grant.getSequence())
                        || (scenario == Scenario.REPLAY && !original[i].equals(grant))) {
                    throw new IllegalStateException("Wrong grant for sequence " + sequences[i]);
                } else if (scenario == Scenario.GRANT) {
                    slots.releaseSlot(jobId, grant);
                }
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            worker.close();
        }
    }
}
