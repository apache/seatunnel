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

package org.apache.seatunnel.engine.e2e.multipipeline;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Test-only synchronization point that keeps a bounded BATCH source from signalling the end of its
 * input until the test releases it.
 *
 * <p>The Zeta cluster used by the engine E2E tests runs entirely inside the test JVM, so a static
 * registry keyed by a per-test hold key is enough to coordinate the test thread with the task
 * thread that owns the reader. A reader that already emitted every row of its splits but withholds
 * {@code signalNoMoreElement()} keeps its pipeline {@code RUNNING} without any timing assumption
 * about how long a finite read delay lasts: the pipeline cannot finish on its own until the test
 * releases the gate. Because the reader keeps polling instead of parking its task thread, a
 * checkpoint or savepoint barrier can still be injected and acknowledged while the pipeline is
 * held, and the task can always be closed.
 *
 * <p>{@link #release(String)} lets the held readers finish their input, while {@link
 * #clear(String)} aborts the hold for teardown: a reader released by teardown must not report the
 * end of its input to a job that is already being stopped. The reader only polls the gate and never
 * parks, so a hold can never block the task thread that has to process a barrier or close.
 */
public final class SavepointPipelineHoldGate {

    /** Armed holds keyed by hold key; a missing entry means "never hold". */
    private static final Map<String, Hold> HOLDS = new ConcurrentHashMap<>();

    private SavepointPipelineHoldGate() {}

    /** One armed hold shared by the test thread and the reader threads of the pipeline. */
    private static final class Hold {
        private final CountDownLatch latch = new CountDownLatch(1);
        private final AtomicInteger holdingReaders = new AtomicInteger();
        /** Whether a released reader may report the end of its input. */
        private volatile boolean finishInputAllowed = true;
    }

    /**
     * Arms the gate: every reader that reaches the end of its input with this key is held until
     * {@link #release(String)}. Arming again after a release installs a fresh hold, which is what
     * the restore half of the test uses to observe the restored pipeline running.
     *
     * @param holdKey unique key shared between the test and the source configuration
     */
    public static void arm(String holdKey) {
        HOLDS.put(holdKey, new Hold());
    }

    /**
     * Releases every reader currently held for the key so it finishes its input, and lets later
     * readers of the same hold pass through immediately. Safe to call repeatedly and for keys that
     * were never armed.
     *
     * @param holdKey the key passed to {@link #arm(String)}
     */
    public static void release(String holdKey) {
        Hold hold = HOLDS.get(holdKey);
        if (hold != null) {
            hold.finishInputAllowed = true;
            hold.latch.countDown();
        }
    }

    /**
     * Aborts the hold: held readers stop holding without reporting the end of their input, which is
     * what teardown needs once the job is already being stopped. The aborted entry stays in the
     * registry so a reader that polls after the teardown still learns that it was aborted instead
     * of reading a missing key as "never held"; arming the same key again replaces the entry.
     *
     * @param holdKey the key passed to {@link #arm(String)}
     */
    public static void clear(String holdKey) {
        Hold hold = HOLDS.get(holdKey);
        if (hold == null) {
            return;
        }
        hold.finishInputAllowed = false;
        hold.latch.countDown();
    }

    /**
     * Returns how many readers are held for the key right now, i.e. how many pipelines the test
     * currently keeps active on purpose.
     *
     * @param holdKey the key passed to {@link #arm(String)}
     * @return number of held readers, zero when the key is unknown
     */
    public static int holdingReaders(String holdKey) {
        Hold hold = HOLDS.get(holdKey);
        return hold == null ? 0 : hold.holdingReaders.get();
    }

    /**
     * Records that a reader reached the end of its input and is now held by the key.
     *
     * <p>The reader reports the hold once and keeps polling, so the task thread is never parked
     * while held: a checkpoint or savepoint barrier can be injected and acknowledged on the
     * coordinator thread between two polls, and a task teardown can still run.
     *
     * @param holdKey the key configured on the source
     * @return whether this call registered a hold; false when the key is not armed
     */
    static boolean beginHold(String holdKey) {
        Hold hold = HOLDS.get(holdKey);
        if (hold == null) {
            return false;
        }
        hold.holdingReaders.incrementAndGet();
        return true;
    }

    /**
     * Records that a held reader gave up its hold, either because the key was released/aborted or
     * because the poll loop is ending.
     *
     * @param holdKey the key configured on the source
     */
    static void endHold(String holdKey) {
        Hold hold = HOLDS.get(holdKey);
        if (hold != null) {
            hold.holdingReaders.decrementAndGet();
        }
    }

    /**
     * Returns whether the key was released or aborted, i.e. whether a held reader must stop holding
     * on its next poll.
     *
     * @param holdKey the key configured on the source
     * @return whether the hold is over; true when the key is unknown as well, because a reader that
     *     is not meant to be held must not stay in the poll loop forever
     */
    static boolean isReleased(String holdKey) {
        Hold hold = HOLDS.get(holdKey);
        return hold == null || hold.latch.getCount() == 0;
    }

    /**
     * Returns whether a reader that stopped holding may report the end of its input.
     *
     * @param holdKey the key configured on the source
     * @return false when the hold was aborted for teardown, true otherwise
     */
    static boolean mayFinishInput(String holdKey) {
        Hold hold = HOLDS.get(holdKey);
        return hold == null || hold.finishInputAllowed;
    }
}
