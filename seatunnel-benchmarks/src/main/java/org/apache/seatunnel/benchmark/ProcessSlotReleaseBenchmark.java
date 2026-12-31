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
import org.apache.seatunnel.benchmark.process.RetainedTaskGroups;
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

/** Return all slots of one job with or without FINISHED contexts awaiting checkpoint callbacks. */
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
public class ProcessSlotReleaseBenchmark extends BenchmarkBase {

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(ProcessSlotReleaseBenchmark.class.getCanonicalName())
                        .build();

        new Runner(options).run();
    }

    @Benchmark
    public void releaseSlotBatch(ReleaseBatch state) {
        for (SlotProfile grant : state.grants) {
            state.slots.releaseSlot(grant.getOwnerJobID(), grant);
        }
    }

    @State(Scope.Thread)
    public static class ReleaseBatch {
        @Param({"16", "64", "256"})
        int batchSize;

        @Param({"false", "true"})
        boolean retained;

        private final ProcessWorkerFixture worker = new ProcessWorkerFixture();
        private RetainedTaskGroups groups;
        private SlotService slots;
        private SlotProfile[] grants;

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            worker.start(batchSize, 1);
            slots = worker.slots();
            if (retained) {
                groups = new RetainedTaskGroups(worker.server());
            }
        }

        @Setup(Level.Invocation)
        public void reserveSlots() throws Throwable {
            grants = worker.reserve(batchSize);
            if (retained) {
                groups.finish(grants);
            }
        }

        @TearDown(Level.Invocation)
        public void verifyRelease() {
            WorkerProfile profile = slots.getWorkerProfile();
            if (profile.getAssignedSlots().length != 0
                    || profile.getUnassignedSlots().length != batchSize
                    || !profile.processSummary().get("reserved").equals(retained ? "1" : "0")) {
                throw new IllegalStateException("Unexpected slot or process retention");
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            worker.close();
        }
    }
}
