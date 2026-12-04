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

package org.apache.seatunnel.engine.e2e.cancelworker;

import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Test-only streaming sink whose writers park inside {@code write()} once the test arms them.
 *
 * <p><b>Why the test needs it.</b> {@code CancelWinsOverWorkerFailureIT} has to keep a graceful
 * cancellation in flight while a worker disappears. A cooperative task acknowledges the cancel
 * immediately, so the job would already be terminal before the worker loss can race it. A writer
 * that parks in {@code write()} and swallows interrupts cannot acknowledge the cancel, which makes
 * the in-flight window an observed fact rather than a timing guess: as long as a chained task is
 * parked, its pipeline cannot reach an end state, so anything that happens to the job in that
 * window happened while the cancellation was still in flight.
 *
 * <p>The writers are not hostile forever: {@link #release()} unparkes them so the cancelled task
 * can finish and the test observes the terminal state. {@link #release()} is also called from the
 * test's {@code finally} block so a failed assertion cannot leave a parked task behind.
 *
 * <p>Because the Zeta cluster of the engine E2E tests runs inside the test JVM, the static fields
 * are the state shared between the test thread and the task threads.
 */
public class CancelWorkerRaceHoldSink implements SeaTunnelSink<SeaTunnelRow, Void, Void, Void> {

    /** Rows handed to all writers, used to prove the job is actually processing rows. */
    private static final AtomicLong RECEIVED_ROWS = new AtomicLong();

    /** Number of sink writers created so far, one per chained source+sink task group. */
    private static final AtomicInteger WRITERS = new AtomicInteger();

    /** Number of writers that have parked inside {@code write()}. */
    private static final AtomicInteger BLOCKED_WRITERS = new AtomicInteger();

    /** Number of parked {@code write()} calls that returned after {@link #release()}. */
    private static final AtomicInteger EXITED_WRITERS = new AtomicInteger();

    /** Interrupts swallowed while parked, i.e. cooperative cancellation notices that arrived. */
    private static final AtomicInteger CANCEL_INTERRUPTS = new AtomicInteger();

    private static final AtomicBoolean ARMED = new AtomicBoolean(false);

    private static final AtomicBoolean RELEASED = new AtomicBoolean(false);

    public static void reset() {
        RECEIVED_ROWS.set(0L);
        WRITERS.set(0);
        BLOCKED_WRITERS.set(0);
        EXITED_WRITERS.set(0);
        CANCEL_INTERRUPTS.set(0);
        ARMED.set(false);
        RELEASED.set(false);
    }

    /** Makes the next {@code write()} call of every writer park until {@link #release()}. */
    public static void arm() {
        ARMED.set(true);
    }

    /** Lets parked writers continue so their tasks can finish and the nodes can shut down. */
    public static void release() {
        RELEASED.set(true);
    }

    public static boolean isArmed() {
        return ARMED.get();
    }

    public static boolean isReleased() {
        return RELEASED.get();
    }

    public static long receivedRows() {
        return RECEIVED_ROWS.get();
    }

    public static int writers() {
        return WRITERS.get();
    }

    public static int blockedWriters() {
        return BLOCKED_WRITERS.get();
    }

    public static int exitedWriters() {
        return EXITED_WRITERS.get();
    }

    public static int cancelInterrupts() {
        return CANCEL_INTERRUPTS.get();
    }

    @Override
    public String getPluginName() {
        return CancelWorkerRaceHoldSinkFactory.IDENTIFIER;
    }

    @Override
    public SinkWriter<SeaTunnelRow, Void, Void> createWriter(SinkWriter.Context context)
            throws IOException {
        return new HoldWriter();
    }

    private static class HoldWriter implements SinkWriter<SeaTunnelRow, Void, Void> {

        /** Each writer parks at most once, so the counters describe the observed window. */
        private boolean parked = false;

        private HoldWriter() {
            WRITERS.incrementAndGet();
        }

        @Override
        public void write(SeaTunnelRow element) throws IOException {
            RECEIVED_ROWS.incrementAndGet();
            if (ARMED.get() && !parked) {
                parked = true;
                awaitRelease();
            }
        }

        @Override
        public Optional<Void> prepareCommit() throws IOException {
            return Optional.empty();
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() throws IOException {}
    }

    private static void awaitRelease() {
        BLOCKED_WRITERS.incrementAndGet();
        try {
            while (!RELEASED.get()) {
                try {
                    Thread.sleep(25L);
                } catch (InterruptedException e) {
                    // Deliberately swallow the interrupt: the cooperative cancel notice must not
                    // be able to unpark this writer, otherwise the in-flight window closes.
                    CANCEL_INTERRUPTS.incrementAndGet();
                }
            }
        } finally {
            EXITED_WRITERS.incrementAndGet();
        }
    }
}
