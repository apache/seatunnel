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
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.ThreadParams;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.CommandLineOptionException;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.util.concurrent.TimeUnit;

/**
 * Measures one IPC exchange over a shared job process channel. The JMH fork plays the executor and
 * starts a dedicated worker peer before the trial. The endpoints use the production codecs and
 * transport with local replies so the timed calls exclude cluster coordination and storage.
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
public class JobProcessIpcBenchmark extends BenchmarkBase {

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(JobProcessIpcBenchmark.class.getCanonicalName())
                        .build();

        new Runner(options).run();
    }

    /** Send one payload and validate the checksum returned by the peer. */
    @Benchmark
    public long ipcRoundTrip(Channel channel, Request request) throws Exception {
        return channel.ipc.roundTrip(request.payload);
    }

    /** The peer must wait for one reverse RPC before completing the outer request. */
    @Benchmark
    public long ipcNestedCall(Channel channel, Request request) throws Exception {
        return channel.ipc.nestedCall(request.payload);
    }

    /**
     * Transfer a byte array or a task acknowledgement containing the same state in 64 KiB blocks.
     * The peer decodes the command and returns a CRC32 without forwarding it to a coordinator.
     */
    @Benchmark
    public long checkpointTransfer(Checkpoint checkpoint) throws Exception {
        return checkpoint.ipc.checkpoint(checkpoint.payload);
    }

    /** Use the same lease operation on an idle channel as a latency reference. */
    @Benchmark
    public boolean leaseIdle(Channel channel) throws Exception {
        return channel.ipc.renewLease();
    }

    /**
     * Queue a lease behind one full segment on the shared writer. Upload setup and verification run
     * outside the timed call. Compare with {@link #leaseIdle(Channel)} for the idle case.
     */
    @Benchmark
    public boolean leaseDuringCheckpoint(Checkpoint checkpoint, Upload upload) throws Exception {
        return checkpoint.ipc.renewLease();
    }

    @State(Scope.Benchmark)
    public static class Channel {
        @Param({"64"})
        private int segmentKiB;

        JobProcessIpcFixture ipc;

        CheckpointFormat format() {
            return CheckpointFormat.BYTES;
        }

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            ipc = new JobProcessIpcFixture(segmentKiB, format());
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            if (ipc != null) {
                ipc.close();
            }
        }
    }

    @State(Scope.Thread)
    public static class Request {
        @Param({"1024", "65536"})
        private int messageBytes;

        private Payload payload;

        @Setup(Level.Trial)
        public void prepare(ThreadParams thread) {
            payload = new Payload(messageBytes, thread.getThreadIndex());
        }
    }

    @State(Scope.Benchmark)
    public static class Checkpoint extends Channel {
        @Param({"BYTES"})
        private CheckpointFormat checkpointFormat;

        @Override
        CheckpointFormat format() {
            return checkpointFormat;
        }

        @Param({"1", "16", "48"})
        private int checkpointMiB;

        private Payload payload;

        @Setup(Level.Trial)
        public void prepare(BenchmarkParams params) {
            if (params.getThreads() != 1) {
                throw new IllegalArgumentException("Run checkpoint transfers with -t 1");
            }
            payload =
                    new Payload(
                            Math.multiplyExact(checkpointMiB, 1024 * 1024), 42, checkpointFormat);
        }
    }

    /** Set up contention and drain each payload outside the sampled lease latency. */
    @State(Scope.Thread)
    public static class Upload {
        @Setup(Level.Invocation)
        public void begin(Checkpoint checkpoint) throws Exception {
            checkpoint.ipc.beginUpload(checkpoint.payload);
        }

        @TearDown(Level.Invocation)
        public void drain(Checkpoint checkpoint) throws Exception {
            checkpoint.ipc.finishUpload(checkpoint.payload);
        }
    }
}
