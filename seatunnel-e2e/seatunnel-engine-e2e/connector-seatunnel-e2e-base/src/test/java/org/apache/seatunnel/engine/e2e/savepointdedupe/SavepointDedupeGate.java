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

package org.apache.seatunnel.engine.e2e.savepointdedupe;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Process-wide rendezvous used by {@link SavepointDedupeSinkWriter} and {@link
 * org.apache.seatunnel.engine.e2e.DuplicateSavepointIT}.
 *
 * <p>The sink fixture runs in the same JVM as the in-process Zeta cluster, so a static gate lets
 * the test hold the savepoint barrier inside {@code SinkWriter#snapshotState(long)} for as long as
 * it needs. While the barrier is held, a second client savepoint request is issued: both requests
 * must be served by the same savepoint operation, so the sink must observe exactly one savepoint
 * snapshot and the job must end once, in {@code SAVEPOINT_DONE}.
 */
public final class SavepointDedupeGate {

    /** State shape written by the sink, {@code rows=<count>}. */
    public static final String STATE_PREFIX = "rows=";

    private static final ConcurrentMap<String, Window> WINDOWS = new ConcurrentHashMap<>();

    private SavepointDedupeGate() {}

    /** Returns the gate for the given sink instance; creates it on first use. */
    public static Window window(String key) {
        return WINDOWS.computeIfAbsent(key, ignored -> new Window());
    }

    /** Replaces the gate for {@code key} so a repeated test run starts from a clean state. */
    public static void reset(String key) {
        WINDOWS.remove(key);
    }

    /** Mutable state of one sink fixture. */
    public static final class Window {

        private final AtomicInteger restoreCalls = new AtomicInteger();
        private final ConcurrentMap<Long, String> snapshotStates = new ConcurrentHashMap<>();

        /** Set when the test asks the next checkpoint's {@code snapshotState} to park. */
        private final AtomicBoolean holdArmed = new AtomicBoolean(false);

        /** Id of the checkpoint whose {@code snapshotState} is (or was) held. */
        private final AtomicLong heldCheckpointId = new AtomicLong(-1L);

        /** True from the moment the held {@code snapshotState} parks until it returns. */
        private final AtomicBoolean holding = new AtomicBoolean(false);

        /** True once the held {@code snapshotState} returned and its ACK could be sent. */
        private final AtomicBoolean holdReturned = new AtomicBoolean(false);

        private final CountDownLatch holdEntered = new CountDownLatch(1);
        private final CountDownLatch releaseHold = new CountDownLatch(1);
        private final CountDownLatch restoreEntered = new CountDownLatch(1);

        private final AtomicReference<String> restoredState = new AtomicReference<>();

        private Window() {}

        public void armNextSnapshotHold() {
            holdArmed.set(true);
        }

        /**
         * Records a real snapshot and parks the first one after {@link #armNextSnapshotHold()}.
         *
         * <p>The park keeps the savepoint checkpoint unacknowledged until the test releases it (or
         * the 180s safety bound elapses), which is what makes the duplicate client request arrive
         * while the first savepoint operation is genuinely in flight.
         */
        public void onSnapshot(long checkpointId, String state) {
            snapshotStates.put(checkpointId, state);
            if (holdArmed.compareAndSet(true, false)) {
                heldCheckpointId.set(checkpointId);
                holding.set(true);
                holdEntered.countDown();
                long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(180);
                while (System.nanoTime() < deadlineNanos) {
                    try {
                        if (releaseHold.await(50, TimeUnit.MILLISECONDS)) {
                            break;
                        }
                    } catch (InterruptedException e) {
                        // A teardown cancel may interrupt the snapshot thread. Keep the barrier
                        // held until the test releases it so the assertion window is preserved.
                        Thread.interrupted();
                    }
                }
                holding.set(false);
                holdReturned.set(true);
            }
        }

        public void onRestored(String state) {
            restoredState.compareAndSet(null, state);
            restoreCalls.incrementAndGet();
            restoreEntered.countDown();
        }

        public boolean awaitHoldEntered(long timeout, TimeUnit unit) throws InterruptedException {
            return holdEntered.await(timeout, unit);
        }

        public boolean awaitRestoreEntered(long timeout, TimeUnit unit)
                throws InterruptedException {
            return restoreEntered.await(timeout, unit);
        }

        public void releaseHeldSnapshot() {
            releaseHold.countDown();
        }

        public long heldCheckpointId() {
            return heldCheckpointId.get();
        }

        public boolean isHolding() {
            return holding.get();
        }

        public boolean isHoldReturned() {
            return holdReturned.get();
        }

        public int restoreCalls() {
            return restoreCalls.get();
        }

        public String restoredState() {
            return restoredState.get();
        }

        public String snapshotState(long checkpointId) {
            return snapshotStates.get(checkpointId);
        }

        public Map<Long, String> snapshotStates() {
            return snapshotStates;
        }
    }
}
