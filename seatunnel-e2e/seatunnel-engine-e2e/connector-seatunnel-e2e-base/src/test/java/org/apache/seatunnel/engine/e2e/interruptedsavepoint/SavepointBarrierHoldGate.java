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

package org.apache.seatunnel.engine.e2e.interruptedsavepoint;

import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Test-only synchronization point between the test thread and the sink task that receives a
 * checkpoint barrier.
 *
 * <p>The Zeta cluster used by the engine E2E tests runs entirely inside the test JVM, so a static
 * registry keyed by a per-test hold key is enough to coordinate the test thread with the task
 * thread that owns the sink writer. A {@code SinkWriter#prepareCommit(long)} entry means the task
 * has already received the checkpoint barrier and has not acknowledged it yet, so parking there
 * freezes the pipeline inside the exact window "savepoint barrier received by the task, not
 * acknowledged to the master".
 *
 * <p>Every barrier parked on the gate reports its checkpoint id, which lets the test prove that the
 * barrier it is holding is the one the coordinator allocated for its savepoint request instead of
 * an unrelated periodic checkpoint. The gate holds barriers one at a time: {@link
 * #releaseCurrent(String)} lets the parked barrier through and keeps the gate armed for the next
 * one, while {@link #release(String)} disarms the key so later barriers (for example the ones of
 * the pipeline restored by the surviving master) pass through immediately.
 *
 * <p>An interrupt delivered while holding (for example from {@code TaskExecutionService#shutdown()}
 * when the worker that owns the task is torn down) does not end the hold: from the master's point
 * of view the barrier must stay unacknowledged until the test decides otherwise. A hard deadline
 * guarantees that a failing test can never leak a thread that blocks forever.
 */
@Slf4j
public final class SavepointBarrierHoldGate {

    /** Upper bound for a single hold so that a broken test cannot block a task thread forever. */
    private static final long MAX_HOLD_MILLIS = TimeUnit.MINUTES.toMillis(10);

    /** Poll interval used by the test side while waiting for a barrier to be parked. */
    private static final long POLL_INTERVAL_MILLIS = 50L;

    /** Armed gates keyed by hold key; a missing entry means "never hold". */
    private static final Map<String, Gate> GATES = new ConcurrentHashMap<>();

    private SavepointBarrierHoldGate() {}

    /**
     * Arms the gate: every checkpoint barrier that reaches a sink writer using this key is parked
     * until the test releases it.
     *
     * @param holdKey unique key shared between the test and the sink configuration
     */
    public static void arm(String holdKey) {
        GATES.put(holdKey, new Gate());
    }

    /**
     * Releases the parked barrier and lets every later barrier pass through immediately. Safe to
     * call repeatedly and for keys that were never armed.
     *
     * @param holdKey the key passed to {@link #arm(String)}
     */
    public static void release(String holdKey) {
        Gate gate = GATES.get(holdKey);
        if (gate != null) {
            gate.releaseAll();
        }
    }

    /**
     * Releases the barrier parked right now but keeps the gate armed, so the next barrier is parked
     * again. Used when the parked barrier turned out not to be the barrier under test (for example
     * a periodic checkpoint that was already in flight when the gate was armed).
     *
     * @param holdKey the key passed to {@link #arm(String)}
     */
    public static void releaseCurrent(String holdKey) {
        Gate gate = GATES.get(holdKey);
        if (gate != null) {
            gate.releaseCurrent();
        }
    }

    /**
     * Releases and forgets the key. Intended for test teardown so that a rerun with the same key
     * can start from a clean registry.
     *
     * @param holdKey the key passed to {@link #arm(String)}
     */
    public static void clear(String holdKey) {
        Gate gate = GATES.remove(holdKey);
        if (gate != null) {
            gate.releaseAll();
        }
    }

    /**
     * Returns how many sink writers are parked on the gate for the key right now.
     *
     * @param holdKey the key passed to {@link #arm(String)}
     * @return number of parked writers, zero when the key is unknown
     */
    public static int holdingWriters(String holdKey) {
        Gate gate = GATES.get(holdKey);
        return gate == null ? 0 : gate.holding.get();
    }

    /**
     * Returns the checkpoint id of the barrier parked right now, or {@code -1} when no barrier is
     * parked for the key.
     *
     * @param holdKey the key passed to {@link #arm(String)}
     */
    public static long heldCheckpointId(String holdKey) {
        Gate gate = GATES.get(holdKey);
        if (gate == null) {
            return -1L;
        }
        BarrierHold held = gate.current.get();
        return held == null ? -1L : held.checkpointId;
    }

    /**
     * Waits until a barrier with a checkpoint id of at least {@code expectAtLeastCheckpointId} is
     * parked on the gate.
     *
     * @param holdKey the key passed to {@link #arm(String)}
     * @param expectAtLeastCheckpointId lower bound for the checkpoint id of the awaited barrier
     * @param timeoutMillis upper bound for the wait
     * @return the checkpoint id of the parked barrier, or {@code -1} when the timeout elapsed
     */
    public static long awaitHeldCheckpointId(
            String holdKey, long expectAtLeastCheckpointId, long timeoutMillis) {
        Gate gate = GATES.get(holdKey);
        if (gate == null) {
            return -1L;
        }
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (true) {
            BarrierHold held = gate.current.get();
            if (held != null && held.checkpointId >= expectAtLeastCheckpointId) {
                return held.checkpointId;
            }
            if (System.nanoTime() >= deadlineNanos) {
                return -1L;
            }
            try {
                Thread.sleep(POLL_INTERVAL_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return -1L;
            }
        }
    }

    /**
     * Parks the calling sink writer until the key is released. Returns immediately when the key was
     * never armed or was already disarmed, so the writers of a restored pipeline never hold again.
     *
     * <p>Interrupts are swallowed while holding and re-asserted on exit: a worker that is shut down
     * interrupts its task threads, but the barrier must still look unacknowledged to the master
     * until the test explicitly releases it.
     *
     * @param holdKey the key configured on the sink
     * @param checkpointId the checkpoint id carried by the barrier that is being acknowledged
     */
    static void awaitBarrierRelease(String holdKey, long checkpointId) {
        Gate gate = GATES.get(holdKey);
        if (gate == null || gate.disarmed) {
            return;
        }
        gate.hold(checkpointId);
    }

    /** Per-key state of the gate. */
    private static final class Gate {

        /** Barrier parked right now, if any. */
        private final AtomicReference<BarrierHold> current = new AtomicReference<>();

        /** Number of writers currently parked. */
        private final AtomicInteger holding = new AtomicInteger();

        /** Set when the key is released: later barriers pass through without holding. */
        private volatile boolean disarmed;

        void releaseAll() {
            disarmed = true;
            releaseCurrent();
        }

        void releaseCurrent() {
            BarrierHold held = current.getAndSet(null);
            if (held != null) {
                held.releaseLatch.countDown();
            }
        }

        void hold(long checkpointId) {
            BarrierHold barrierHold = new BarrierHold(checkpointId);
            current.set(barrierHold);
            holding.incrementAndGet();
            boolean interrupted = false;
            long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(MAX_HOLD_MILLIS);
            try {
                while (true) {
                    if (disarmed) {
                        return;
                    }
                    long remainingNanos = deadlineNanos - System.nanoTime();
                    if (remainingNanos <= 0) {
                        log.warn(
                                "Barrier {} was not released within {} ms, giving up the hold",
                                checkpointId,
                                MAX_HOLD_MILLIS);
                        return;
                    }
                    try {
                        if (barrierHold.releaseLatch.await(remainingNanos, TimeUnit.NANOSECONDS)) {
                            return;
                        }
                    } catch (InterruptedException interruptedException) {
                        // Keep holding: the worker/task teardown interrupts task threads, but the
                        // barrier has to stay unacknowledged for the master until the test releases
                        // the gate.
                        interrupted = true;
                    }
                }
            } finally {
                current.compareAndSet(barrierHold, null);
                holding.decrementAndGet();
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    /** Single parked barrier. */
    private static final class BarrierHold {

        private final long checkpointId;

        private final CountDownLatch releaseLatch = new CountDownLatch(1);

        private BarrierHold(long checkpointId) {
            this.checkpointId = checkpointId;
        }
    }
}
