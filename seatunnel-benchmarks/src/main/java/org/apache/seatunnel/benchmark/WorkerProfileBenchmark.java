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

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.SerializationService;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;

/** Separate snapshot creation, encoding and decoding on a half-occupied process worker. */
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
public class WorkerProfileBenchmark extends BenchmarkBase {

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(WorkerProfileBenchmark.class.getCanonicalName())
                        .build();

        new Runner(options).run();
    }

    @Benchmark
    public WorkerProfile snapshot(ProfileState state) {
        return state.snapshot();
    }

    @Benchmark
    public Data serialize(ProfileState state) {
        return state.serialize();
    }

    @Benchmark
    public WorkerProfile deserialize(ProfileState state) {
        return state.deserialize();
    }

    @State(Scope.Thread)
    public static class ProfileState {
        @Param({"16", "64", "256"})
        int slotCount;

        @Param({"1", "8"})
        int activeJobs;

        private final ProcessWorkerFixture worker = new ProcessWorkerFixture();
        private SlotService slots;
        private SerializationService serializer;
        private WorkerProfile profile;
        private Data encoded;

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            if (slotCount % 2 != 0 || activeJobs > slotCount / 2) {
                throw new IllegalArgumentException("Half the slots must cover all active jobs");
            }
            worker.start(slotCount, activeJobs);
            worker.reserve(slotCount / 2);
            slots = worker.slots();
            serializer = worker.server().getNodeEngine().getSerializationService();
            profile = snapshot();
            encoded = serialize();
            WorkerProfile copy = deserialize();
            if (!Arrays.equals(profile.getAssignedSlots(), copy.getAssignedSlots())
                    || !Arrays.equals(profile.getUnassignedSlots(), copy.getUnassignedSlots())
                    || !profile.getAttributes().equals(copy.getAttributes())
                    || !profile.processSummary().equals(copy.processSummary())
                    || !copy.accepts(activeJobs, 128)
                    || copy.accepts(activeJobs, 64)
                    || copy.accepts(activeJobs + 1L)) {
                throw new IllegalStateException("Worker snapshot lost slot or admission state");
            }
        }

        private WorkerProfile snapshot() {
            return slots.getWorkerProfile();
        }

        private Data serialize() {
            return serializer.toData(profile);
        }

        private WorkerProfile deserialize() {
            return serializer.toObject(encoded);
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            worker.close();
        }
    }
}
