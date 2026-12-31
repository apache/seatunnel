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
package org.apache.seatunnel.engine.e2e.finalcheckpointcancel;

import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Gate that parks the hold sink writer inside {@code snapshotState()} of a barrier.
 *
 * <p>The park is deliberate about interrupts: cancelling a task interrupts its thread, and a writer
 * that gave up its hold on that interrupt would acknowledge the checkpoint before the test could
 * observe the cancel landing on an unacknowledged final checkpoint. The hold therefore only ends
 * when the test releases the key (or after a hard upper bound that keeps a broken test from
 * blocking a task thread forever). The interrupt is remembered and the flag is restored when the
 * hold ends, so the task notices the cancellation right after its late acknowledgement.
 */
@Slf4j
public final class FinalCheckpointCancelGate {

    /** Upper bound for a single hold so that a broken test cannot block a task thread forever. */
    private static final long MAX_HOLD_MILLIS = TimeUnit.MINUTES.toMillis(10);

    /** Armed gates keyed by probe key; a missing entry means "never hold". */
    private static final Map<String, CountDownLatch> LATCHES = new ConcurrentHashMap<>();

    /** Number of writers currently blocked inside snapshotState() per probe key. */
    private static final Map<String, AtomicInteger> HOLDING_WRITERS = new ConcurrentHashMap<>();

    /** Id of the checkpoint currently held per probe key. */
    private static final Map<String, AtomicLong> HELD_CHECKPOINT_IDS = new ConcurrentHashMap<>();

    /** Whether a held writer was interrupted while parked, per probe key. */
    private static final Map<String, AtomicBoolean> INTERRUPTED_WHILE_HOLDING =
            new ConcurrentHashMap<>();

    private FinalCheckpointCancelGate() {}

    /**
     * Arms the gate: every writer that snapshots after this call blocks until {@link
     * #release(String)}.
     *
     * @param probeKey unique key shared between the test and the sink configuration
     */
    public static void arm(String probeKey) {
        LATCHES.put(probeKey, new CountDownLatch(1));
        HOLDING_WRITERS.putIfAbsent(probeKey, new AtomicInteger());
        HELD_CHECKPOINT_IDS.putIfAbsent(probeKey, new AtomicLong(-1L));
        INTERRUPTED_WHILE_HOLDING.putIfAbsent(probeKey, new AtomicBoolean());
    }

    /**
     * Releases every writer currently blocked for the key. Snapshots taken after the release pass
     * through until the key is armed again.
     *
     * @param probeKey the key passed to {@link #arm(String)}
     */
    public static void release(String probeKey) {
        CountDownLatch latch = LATCHES.get(probeKey);
        if (latch != null) {
            latch.countDown();
        }
    }

    /** Releases and forgets the key, used by test teardown. */
    public static void clear(String probeKey) {
        release(probeKey);
        LATCHES.remove(probeKey);
        HOLDING_WRITERS.remove(probeKey);
        HELD_CHECKPOINT_IDS.remove(probeKey);
        INTERRUPTED_WHILE_HOLDING.remove(probeKey);
    }

    /**
     * Returns how many writers are blocked inside snapshotState() for the key right now.
     *
     * @param probeKey the key passed to {@link #arm(String)}
     * @return number of held writers, zero when the key is unknown
     */
    public static int holdingWriters(String probeKey) {
        AtomicInteger counter = HOLDING_WRITERS.get(probeKey);
        return counter == null ? 0 : counter.get();
    }

    /**
     * Returns the id of the checkpoint that the gate is currently holding, or {@code -1} when no
     * snapshot entered the gate yet.
     *
     * @param probeKey the key passed to {@link #arm(String)}
     */
    public static long heldCheckpointId(String probeKey) {
        AtomicLong id = HELD_CHECKPOINT_IDS.get(probeKey);
        return id == null ? -1L : id.get();
    }

    /**
     * Returns whether a held writer was interrupted while parked for the key.
     *
     * @param probeKey the key passed to {@link #arm(String)}
     */
    public static boolean interruptedWhileHolding(String probeKey) {
        AtomicBoolean flag = INTERRUPTED_WHILE_HOLDING.get(probeKey);
        return flag != null && flag.get();
    }

    /**
     * Blocks the calling writer until the key is released. Returns immediately when the key was
     * never armed or its latch was already released, so checkpoints of an unarmed job pass through.
     *
     * @param probeKey the key configured on the sink
     * @param checkpointId the checkpoint whose barrier is being acknowledged
     */
    static void awaitRelease(String probeKey, long checkpointId) {
        CountDownLatch latch = LATCHES.get(probeKey);
        if (latch == null) {
            return;
        }
        AtomicInteger counter =
                HOLDING_WRITERS.computeIfAbsent(probeKey, key -> new AtomicInteger());
        HELD_CHECKPOINT_IDS.computeIfAbsent(probeKey, key -> new AtomicLong(-1L)).set(checkpointId);
        counter.incrementAndGet();
        log.warn("Holding snapshot of checkpoint {} on key {}", checkpointId, probeKey);
        boolean interrupted = false;
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(MAX_HOLD_MILLIS);
        try {
            while (true) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0) {
                    log.warn(
                            "Key {} was not released within {} ms, giving up the hold",
                            probeKey,
                            MAX_HOLD_MILLIS);
                    return;
                }
                try {
                    if (latch.await(remainingNanos, TimeUnit.NANOSECONDS)) {
                        return;
                    }
                } catch (InterruptedException interruptedException) {
                    // The cancel interrupts the task thread; the checkpoint must stay
                    // unacknowledged until the test releases the hold.
                    interrupted = true;
                    INTERRUPTED_WHILE_HOLDING
                            .computeIfAbsent(probeKey, key -> new AtomicBoolean())
                            .set(true);
                }
            }
        } finally {
            counter.decrementAndGet();
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            log.warn("Released snapshot of checkpoint {} on key {}", checkpointId, probeKey);
        }
    }
}
