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

import org.apache.seatunnel.benchmark.process.PipelineSlotLookupFixture;
import org.apache.seatunnel.benchmark.process.ProcessWorkerFixture;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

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

/** Resolve every task group in a pipeline against the local Hazelcast member. */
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
public class PipelineSlotLookupBenchmark extends BenchmarkBase {

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(PipelineSlotLookupBenchmark.class.getCanonicalName())
                        .build();

        new Runner(options).run();
    }

    /** Resolve the persisted grants read by deployment. */
    @Benchmark
    public SlotProfile[] deploymentSlots(PipelineState state) {
        return state.pipeline.deploymentSlots();
    }

    /** Resolve those same grants and check each against the worker's live assignments. */
    @Benchmark
    public SlotProfile[] failoverSlots(PipelineState state) {
        return state.pipeline.failoverSlots();
    }

    @State(Scope.Thread)
    public static class PipelineState {
        @Param({"16", "64", "256"})
        int groupCount;

        private final ProcessWorkerFixture worker = new ProcessWorkerFixture();
        private PipelineSlotLookupFixture pipeline;

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            worker.start(groupCount, 1);
            pipeline = new PipelineSlotLookupFixture(worker, groupCount);
        }

        @TearDown(Level.Invocation)
        public void verify() {
            pipeline.verify();
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            worker.close();
        }
    }
}
