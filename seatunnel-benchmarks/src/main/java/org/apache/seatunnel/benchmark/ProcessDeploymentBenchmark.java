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

import org.apache.seatunnel.benchmark.process.ProcessDeploymentFixture;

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

/** Separate process readiness from acknowledged deployments on a running job JVM. */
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
public class ProcessDeploymentBenchmark extends BenchmarkBase {

    /** Includes process creation, bootstrap, channel initialization and the READY reply. */
    @Benchmark
    public long launchToReady(ColdStart state) throws Exception {
        return state.executor.launch();
    }

    /** Sequential DEPLOY requests through the last deployment result, excluding cleanup. */
    @Benchmark
    public int deployTaskGroups(Running state) throws Exception {
        return state.executor.deploy();
    }

    @State(Scope.Thread)
    public static class ColdStart {
        ProcessDeploymentFixture executor;

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            executor = new ProcessDeploymentFixture(1);
        }

        @TearDown(Level.Invocation)
        public void stop() throws Exception {
            executor.stop();
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            executor.close();
        }
    }

    @State(Scope.Thread)
    public static class Running {
        @Param({"1", "8"})
        int groupCount;

        ProcessDeploymentFixture executor;

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            executor = new ProcessDeploymentFixture(groupCount);
            executor.launch();
        }

        @Setup(Level.Invocation)
        public void prepare() {
            executor.prepare();
        }

        @TearDown(Level.Invocation)
        public void clean() throws Exception {
            executor.clean();
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            executor.close();
        }
    }

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(ProcessDeploymentBenchmark.class.getCanonicalName())
                        .build();

        new Runner(options).run();
    }
}
