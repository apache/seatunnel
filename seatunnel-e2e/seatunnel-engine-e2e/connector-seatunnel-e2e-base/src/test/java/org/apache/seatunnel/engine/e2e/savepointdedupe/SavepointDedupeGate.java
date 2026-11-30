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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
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
 * the test hold a checkpoint barrier inside {@code SinkWriter#snapshotState(long)} for as long as
 * it needs. While the savepoint barrier is held, a duplicate savepoint request is issued: both
 * requests must be served by the same savepoint operation, so the sink must observe exactly one
 * savepoint snapshot and the job must end once, in {@code SAVEPOINT_DONE}.
 *
 * <p>The gate is deliberately reusable instead of one-shot. The periodic checkpoint timer keeps
 * running under the test's feet, so the barrier that first arrives after the hold is armed is not
 * guaranteed to be the savepoint. When a periodic checkpoint wins the gate the test releases it and
 * re-arms, so a legitimately scheduled periodic checkpoint can never be mistaken for a broken
 * savepoint. A barrier that is released this way is never dropped: {@link Window#snapshotState} and
 * {@link Window#snapshotCallIds()} keep every snapshot that actually crossed the sink.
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

        /**
         * Every {@code snapshotState} invocation in call order. A map keyed by checkpoint id only
         * proves how many distinct ids were seen; a barrier that reached the sink twice under the
         * same id would be invisible there, so the ordered call log is what proves that the sink
         * observed the savepoint barrier exactly once.
         */
        private final List<Long> snapshotCallIds = new CopyOnWriteArrayList<>();

        /** Guards the arming/epoch transition so release and re-arm cannot race an arrival. */
        private final Object handoff = new Object();

        /** Set when the test asks the next checkpoint's {@code snapshotState} to park. */
        private final AtomicBoolean holdArmed = new AtomicBoolean(false);

        /**
         * Highest hold epoch that the test has released. A hold parks while {@code
         * releasedUpToEpoch <} its own epoch, so releasing one hold can never release the hold that
         * follows it: the release is scoped to the epoch the test actually observed.
         */
        private final AtomicInteger releasedUpToEpoch = new AtomicInteger();

        /** Id of the checkpoint whose {@code snapshotState} is (or was) held. */
        private final AtomicLong heldCheckpointId = new AtomicLong(-1L);

        /**
         * Epoch whose held {@code snapshotState} is parked right now, {@code 0} when none is.
         *
         * <p>A returning hold only clears its own epoch, so the return of a released hold cannot
         * make the gate look idle while a successor hold is already parked behind the observer.
         */
        private final AtomicInteger parkedEpoch = new AtomicInteger();

        /** Incremented every time a held {@code snapshotState} parks; the test waits on it. */
        private final AtomicInteger holdEpoch = new AtomicInteger();

        /** Incremented every time a held {@code snapshotState} returns. */
        private final AtomicInteger holdReturnedEpoch = new AtomicInteger();

        private final AtomicReference<String> restoredState = new AtomicReference<>();

        private Window() {}

        /**
         * Arms the gate for the next barrier that reaches the sink.
         *
         * <p>Arming only asks the next arrival to park; it never releases an existing hold. A hold
         * is released by naming its epoch in {@link #releaseAndRearmNextHold(int)} or by {@link
         * #releaseHeldSnapshot()}, so no release/re-arm interval exists in which an arrival could
         * pass through the gate unheld.
         */
        public void armNextSnapshotHold() {
            synchronized (handoff) {
                holdArmed.set(true);
            }
        }

        /**
         * Records a real snapshot and parks the next one after {@link #armNextSnapshotHold()}.
         *
         * <p>The park keeps the checkpoint unacknowledged until the test releases it (or the 180s
         * safety bound elapses), which is what makes the duplicate client request arrive while the
         * first savepoint operation is genuinely in flight.
         */
        public void onSnapshot(long checkpointId, String state) {
            snapshotCallIds.add(checkpointId);
            snapshotStates.put(checkpointId, state);
            int epoch;
            synchronized (handoff) {
                if (!holdArmed.compareAndSet(true, false)) {
                    return;
                }
                // Publish the parked epoch before the epoch counter, so a reader that observes the
                // epoch also observes this hold as parked.
                epoch = holdEpoch.get() + 1;
                heldCheckpointId.set(checkpointId);
                parkedEpoch.set(epoch);
                holdEpoch.set(epoch);
            }
            try {
                long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(180);
                while (System.nanoTime() < deadlineNanos) {
                    // The release is scoped to the observed epoch: a hold that follows a released
                    // one keeps parking until the test names that later epoch as well.
                    if (releasedUpToEpoch.get() >= epoch) {
                        break;
                    }
                    try {
                        Thread.sleep(20L);
                    } catch (InterruptedException e) {
                        // A teardown cancel may interrupt the snapshot thread. Keep the barrier
                        // held until the test releases it so the assertion window is preserved.
                        Thread.interrupted();
                    }
                }
            } finally {
                // Scoped to this epoch: a successor that parked in the meantime keeps its own epoch
                // visible, so acknowledging this return cannot hide the successor hold.
                parkedEpoch.compareAndSet(epoch, 0);
                holdReturnedEpoch.incrementAndGet();
            }
        }

        public void onRestored(String state) {
            restoredState.compareAndSet(null, state);
            restoreCalls.incrementAndGet();
        }

        /** Waits until a hold newer than {@code afterEpoch} is parked and still held. */
        public boolean awaitHeld(int afterEpoch, long timeout, TimeUnit unit) {
            long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
            while (System.nanoTime() < deadlineNanos) {
                if (parkedEpoch.get() > afterEpoch) {
                    return true;
                }
                try {
                    Thread.sleep(20L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return false;
        }

        /**
         * Waits until the hold identified by {@code epoch} has returned to the task.
         *
         * <p>The acknowledgment is derived from the returned-epoch counter alone. It must not also
         * require the gate to be globally idle: after {@link #releaseAndRearmNextHold(int)} the
         * next barrier may take the arm and park as {@code epoch + 1} before the test thread gets
         * to observe the release, and {@code holding} would then describe that successor hold. The
         * released epoch has still returned correctly in that schedule, so requiring {@code
         * !holding} would time out a healthy fixture and prevent the caller from ever reaching
         * {@link #awaitHeld(int, long, TimeUnit)} to consume the parked successor.
         */
        public boolean awaitHoldReturned(int epoch, long timeout, TimeUnit unit) {
            long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
            while (System.nanoTime() < deadlineNanos) {
                if (holdReturnedEpoch.get() >= epoch) {
                    return true;
                }
                try {
                    Thread.sleep(20L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return false;
        }

        /** Releases the hold that is currently parked, without arming the next barrier. */
        public void releaseHeldSnapshot() {
            synchronized (handoff) {
                releasedUpToEpoch.set(holdEpoch.get());
            }
        }

        /**
         * Releases the hold the test has observed and arms the next barrier in one atomic handoff.
         *
         * <p>{@code epochToRelease} is the epoch the caller actually observed parked. Naming it
         * keeps the release scoped to that hold: if a new barrier has already taken the arm and
         * parked as {@code epochToRelease + 1}, that hold is not released by this call, so a
         * checkpoint that arrives during the handoff can neither pass through unheld nor be
         * released unseen.
         */
        public void releaseAndRearmNextHold(int epochToRelease) {
            synchronized (handoff) {
                releasedUpToEpoch.set(epochToRelease);
                holdArmed.set(true);
            }
        }

        public long heldCheckpointId() {
            return heldCheckpointId.get();
        }

        public int holdEpoch() {
            return holdEpoch.get();
        }

        public boolean isHolding() {
            return parkedEpoch.get() != 0;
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

        /** Ordered log of every barrier that reached {@code snapshotState}, one entry per call. */
        public List<Long> snapshotCallIds() {
            return Collections.unmodifiableList(new ArrayList<>(snapshotCallIds));
        }
    }
}
