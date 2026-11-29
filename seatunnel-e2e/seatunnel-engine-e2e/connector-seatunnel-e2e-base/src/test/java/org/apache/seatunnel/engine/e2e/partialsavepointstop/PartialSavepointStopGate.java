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

package org.apache.seatunnel.engine.e2e.partialsavepointstop;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Process-wide rendezvous between {@link PartialSavepointStopSinkWriter} and {@link
 * org.apache.seatunnel.engine.e2e.ForceStopDuringPartialSavepointIT}.
 *
 * <p>The test-only sink runs in the same JVM as the in-process Zeta cluster, so a static window per
 * pipeline lets the test decide exactly which pipeline of a multi-pipeline job acknowledges the
 * savepoint barrier and which one parks inside {@code SinkWriter#snapshotState(long)}. That split
 * is the whole point of the fixture: the engine must not report a savepoint as done when only one
 * pipeline stored one, and a force stop that arrives in that window must end the job through the
 * stop path instead of completing the half-done savepoint.
 */
public final class PartialSavepointStopGate {

    /** Writer-state shape written by the sink, {@code rows=<count>}. */
    public static final String STATE_PREFIX = "rows=";

    /**
     * Safety bound of a parked snapshot: the gate leaves the hold after this period even when the
     * test never releases it, so a failed test cannot leak the sink thread forever. It is a hang
     * guard, not a substitute for the bounded window the test itself has to assert against.
     */
    public static final long HOLD_SAFETY_TIMEOUT_SECONDS = 180L;

    private static final ConcurrentMap<String, Window> WINDOWS = new ConcurrentHashMap<>();

    private PartialSavepointStopGate() {}

    /** Returns the window of one pipeline of the job; creates it on first use. */
    public static Window window(String key) {
        return WINDOWS.computeIfAbsent(key, ignored -> new Window());
    }

    /** Drops every window of a previous test run. */
    public static void reset() {
        WINDOWS.clear();
    }

    /** Mutable state of one pipeline's sink. */
    public static final class Window {

        private final AtomicLong rows = new AtomicLong();
        private final AtomicLong lastCheckpointId = new AtomicLong(-1L);
        private final AtomicInteger snapshotCalls = new AtomicInteger();
        private final AtomicInteger restoreCalls = new AtomicInteger();
        private final AtomicBoolean holdArmed = new AtomicBoolean(false);
        private final AtomicBoolean holding = new AtomicBoolean(false);
        private final AtomicBoolean holdReturned = new AtomicBoolean(false);

        private final CountDownLatch holdEntered = new CountDownLatch(1);
        private final CountDownLatch releaseHold = new CountDownLatch(1);

        private final Map<Long, String> snapshotStates = new ConcurrentHashMap<>();

        private Window() {}

        /** Makes the next real checkpoint's snapshot call park until the test releases it. */
        public void armSnapshotHold() {
            holdArmed.set(true);
        }

        /**
         * Records a snapshot and parks the first one after {@link #armSnapshotHold()}.
         *
         * <p>Interrupts are swallowed on purpose: a force stop cancels the task while it is parked
         * here, and the test needs the barrier to stay unacknowledged until it has verified the
         * job's terminal state. The {@link #HOLD_SAFETY_TIMEOUT_SECONDS} bound only protects a
         * failed test from leaking a thread.
         */
        public void onSnapshot(long checkpointId, String state) {
            snapshotCalls.incrementAndGet();
            lastCheckpointId.set(checkpointId);
            snapshotStates.put(checkpointId, state);
            if (!holdArmed.compareAndSet(true, false)) {
                return;
            }
            holding.set(true);
            holdEntered.countDown();
            long deadlineNanos =
                    System.nanoTime() + TimeUnit.SECONDS.toNanos(HOLD_SAFETY_TIMEOUT_SECONDS);
            while (System.nanoTime() < deadlineNanos) {
                try {
                    if (releaseHold.await(50, TimeUnit.MILLISECONDS)) {
                        break;
                    }
                } catch (InterruptedException e) {
                    Thread.interrupted();
                }
            }
            holding.set(false);
            holdReturned.set(true);
        }

        public void onRestore(String restoredState) {
            restoreCalls.incrementAndGet();
            rows.set(parseRows(restoredState));
        }

        public void onRow() {
            rows.incrementAndGet();
        }

        public boolean awaitHoldEntered(long timeout, TimeUnit unit) throws InterruptedException {
            return holdEntered.await(timeout, unit);
        }

        public void releaseHeldSnapshot() {
            releaseHold.countDown();
        }

        public boolean isHolding() {
            return holding.get();
        }

        public boolean isHoldReturned() {
            return holdReturned.get();
        }

        public long rows() {
            return rows.get();
        }

        public long lastCheckpointId() {
            return lastCheckpointId.get();
        }

        public int snapshotCalls() {
            return snapshotCalls.get();
        }

        public int restoreCalls() {
            return restoreCalls.get();
        }

        public Map<Long, String> snapshotStates() {
            return snapshotStates;
        }

        private static long parseRows(String state) {
            if (state == null || !state.startsWith(STATE_PREFIX)) {
                return 0L;
            }
            try {
                return Long.parseLong(state.substring(STATE_PREFIX.length()));
            } catch (NumberFormatException e) {
                throw new IllegalStateException("unexpected writer state: " + state, e);
            }
        }
    }
}
