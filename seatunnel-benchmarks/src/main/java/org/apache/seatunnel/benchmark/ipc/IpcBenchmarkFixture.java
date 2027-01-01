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

package org.apache.seatunnel.benchmark.ipc;

import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

import java.util.Random;
import java.util.zip.CRC32;

/**
 * Per-scenario inputs for the IPC benchmark. JMH combines the parameters of every state reachable
 * from a benchmark method. Keeping the two sizes on separate states avoids running the idle probe
 * for each payload size or multiplying the round trips by the number of competing transfers.
 *
 * <p>Each fixture borrows one thread-scoped context for the entire trial. Only the context opens
 * and closes the connection.
 */
public final class IpcBenchmarkFixture {

    private IpcBenchmarkFixture() {}

    /**
     * Prepare the payload and expected CRC32 once per trial. Each timed round trip includes the
     * peer's CRC32 calculation and the sender's verification of the receipt.
     */
    @State(Scope.Thread)
    public static class RoundTripFixture {
        @Param({"1024", "65536", "1048576"})
        private int messageBytes;

        @Param({"false", "true"})
        private boolean transferOwnership;

        private SeaTunnelIpcEnvironmentContext context;
        private Payload payload;

        @Setup(Level.Trial)
        public void setUp(SeaTunnelIpcEnvironmentContext context) {
            this.context = context;
            payload = new Payload(messageBytes, transferOwnership);
        }

        /** Include the peer's checksum receipt in the measured round trip. */
        public long execute() throws Exception {
            long id = context.send(payload.writer);
            return context.expectReceipt(id, payload.checksum);
        }
    }

    /**
     * Baseline for {@link UploadFixture}. Both fixtures time the same probe and receipt. The idle
     * fixture has no payload parameters, so JMH runs it once per segment size.
     */
    @State(Scope.Thread)
    public static class IdleFixture {
        private SeaTunnelIpcEnvironmentContext context;

        /** Bind the ready channel before warmup and reuse it across all probes in this trial. */
        @Setup(Level.Trial)
        public void setUp(SeaTunnelIpcEnvironmentContext context) {
            this.context = context;
        }

        /** Send one priority probe and wait for its receipt on the idle channel. */
        public long execute() throws Exception {
            return context.probe();
        }
    }

    /**
     * Setup queues a large frame and pauses the writer before its first full segment. The timed
     * call queues the same probe as {@link IdleFixture}, releases the writer and waits for the
     * probe receipt. This includes transmission of the first segment. Teardown waits for and
     * verifies the large frame's receipt.
     */
    @State(Scope.Thread)
    public static class UploadFixture {
        @Param({"1", "16"})
        private int transferMiB;

        @Param({"false", "true"})
        private boolean transferOwnership;

        private SeaTunnelIpcEnvironmentContext context;
        private Payload payload;
        private long transferId;

        @Setup(Level.Trial)
        public void setUp(SeaTunnelIpcEnvironmentContext context) {
            // Retain this exact connection for setup, probe and verification. Receipts from two
            // different peers cannot establish whether the probe overtook the transfer.
            this.context = context;
            int bytes = Math.multiplyExact(transferMiB, 1024 * 1024);
            if (bytes <= context.segmentBytes()) {
                throw new IllegalArgumentException("The transfer must span multiple segments");
            }
            payload = new Payload(bytes, transferOwnership);
        }

        /** Park the writer before its first full segment so each probe sees the same contention. */
        @Setup(Level.Invocation)
        public void begin() throws Exception {
            transferId = context.beginTransfer(payload.writer);
        }

        /** The probe must receive the next receipt, ahead of the competing data frame. */
        public long execute() throws Exception {
            return context.probe();
        }

        /** Verify the interrupted transfer before the next invocation can reuse the channel. */
        @TearDown(Level.Invocation)
        public void finish() throws Exception {
            context.expectReceipt(transferId, payload.checksum);
        }
    }

    private static final class Payload {
        final OutboundFrame.PayloadWriter writer;
        final long checksum;

        Payload(int length, boolean transferOwnership) {
            byte[] bytes = new byte[length];
            new Random(42).nextBytes(bytes);
            CRC32 crc = new CRC32();
            crc.update(bytes);
            checksum = crc.getValue();
            // The trial never mutates these bytes again. Both variants reuse the same input.
            writer = transferOwnership ? IpcPayload.takeOwnership(bytes) : out -> out.write(bytes);
        }
    }
}
