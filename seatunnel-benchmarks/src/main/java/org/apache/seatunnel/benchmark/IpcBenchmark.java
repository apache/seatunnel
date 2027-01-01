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

import org.apache.seatunnel.benchmark.ipc.IpcBenchmarkFixture.ForwardFixture;
import org.apache.seatunnel.benchmark.ipc.IpcBenchmarkFixture.IdleFixture;
import org.apache.seatunnel.benchmark.ipc.IpcBenchmarkFixture.RoundTripFixture;
import org.apache.seatunnel.benchmark.ipc.IpcBenchmarkFixture.UploadFixture;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.CommandLineOptionException;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.util.concurrent.TimeUnit;

/**
 * Measures the complete trip across two JVMs, including framing, pipe I/O and a checksum receipt.
 * Each JMH thread uses one dedicated peer for the trial. Process startup and payload generation are
 * outside the measured operations. The fork options apply to the JMH worker JVM only. The peer
 * starts separately with the same Java executable and its default JVM settings.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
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
public class IpcBenchmark extends BenchmarkBase {

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(IpcBenchmark.class.getCanonicalName())
                        .build();

        new Runner(options).run();
    }

    /** Measures a data frame and its checksum receipt, including transfers across segments. */
    @Benchmark
    public long roundTrip(RoundTripFixture fixture) throws Exception {
        return fixture.execute();
    }

    /**
     * Includes replacing a message prefix, forwarding the retained body and verifying the receipt.
     */
    @Benchmark
    public long forward(ForwardFixture fixture) throws Exception {
        return fixture.execute();
    }

    /** Measures priority probe latency on an idle channel as the baseline for a busy channel. */
    @Benchmark
    public long priorityIdle(IdleFixture fixture) throws Exception {
        return fixture.execute();
    }

    /** Times the probe while the fixture verifies the competing transfer outside the sample. */
    @Benchmark
    public long priorityDuringTransfer(UploadFixture fixture) throws Exception {
        return fixture.execute();
    }
}
