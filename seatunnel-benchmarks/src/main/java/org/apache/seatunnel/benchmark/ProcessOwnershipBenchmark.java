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

import org.apache.seatunnel.benchmark.process.ProcessOwnershipFixture;
import org.apache.seatunnel.benchmark.process.ProcessWorkerFixture;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;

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

import java.util.Map;
import java.util.concurrent.TimeUnit;

/** One local renewal batch, from deduplication through the master's slot lookup and reply. */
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
public class ProcessOwnershipBenchmark extends BenchmarkBase {

    @Benchmark
    public Map<OwnershipClaim, Byte> checkOwnership(OwnershipState state) {
        return state.fixture.check();
    }

    @State(Scope.Thread)
    public static class OwnershipState {
        @Param({"16", "64", "256"})
        int groupCount;

        /** In the mixed batch, every fourth claim comes from a superseded deployment. */
        @Param({"false", "true"})
        boolean stale;

        private final ProcessWorkerFixture worker = new ProcessWorkerFixture();
        private ProcessOwnershipFixture fixture;

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            worker.start(groupCount, 1);
            fixture = new ProcessOwnershipFixture(worker, groupCount, stale);
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            worker.close();
        }
    }

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(ProcessOwnershipBenchmark.class.getCanonicalName())
                        .build();

        new Runner(options).run();
    }
}
