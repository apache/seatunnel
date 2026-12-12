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

package org.apache.seatunnel.engine.e2e.failedjobrestore;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Backpressure writer of {@link FailOnceSink}.
 *
 * <p>Each row sleeps for {@link #WRITE_DELAY_MILLIS} so the source keeps emitting slowly enough for
 * periodic checkpoints to complete while the pipeline is live, and the test decides, after it has
 * observed a completed checkpoint, when the single failure should happen ({@link #armAfter(int)}).
 * Arming on a write count rather than wall-clock time keeps the failure deterministic: it always
 * happens strictly after the checkpoint the test observed. {@link #ARMED} flips before the throw,
 * so the restored job never fails a second time.
 */
public class FailOnceSinkWriter implements SinkWriter<SeaTunnelRow, Void, Void> {

    /** Delay per row, keeping the pipeline slow enough for live checkpoints but still short. */
    public static final long WRITE_DELAY_MILLIS = 2L;

    private static final AtomicInteger WRITE_COUNT = new AtomicInteger();
    private static final AtomicInteger INJECTED_FAILURES = new AtomicInteger();
    private static volatile boolean ARMED = false;
    private static volatile int failAtWriteCount = Integer.MAX_VALUE;

    /** Set when the test asks the next {@code snapshotState} call to park. */
    private static final AtomicBoolean SNAPSHOT_HOLD_ARMED = new AtomicBoolean(false);

    /** Set by {@link #releaseSnapshotHold()} for the snapshot that is currently parked. */
    private static final AtomicBoolean SNAPSHOT_HOLD_RELEASE = new AtomicBoolean(false);

    /** True from the moment a parked {@code snapshotState} starts until it returns. */
    private static final AtomicBoolean SNAPSHOT_HOLDING = new AtomicBoolean(false);

    /** Lowest checkpoint id whose {@code snapshotState} may park once the gate is armed. */
    private static volatile long snapshotHoldFromId = Long.MAX_VALUE;

    /** Checkpoint id of the parked {@code snapshotState}, or {@code -1} when none is parked. */
    private static volatile long heldSnapshotCheckpointId = -1L;

    /** Highest checkpoint id that reached {@code snapshotState}, or {@code -1} for none. */
    private static volatile long lastSnapshotCheckpointId = -1L;

    /** Clears the counters and disarms the failure; called before the first job submission. */
    public static void reset() {
        WRITE_COUNT.set(0);
        INJECTED_FAILURES.set(0);
        ARMED = false;
        failAtWriteCount = Integer.MAX_VALUE;
        SNAPSHOT_HOLD_RELEASE.set(false);
        SNAPSHOT_HOLDING.set(false);
        SNAPSHOT_HOLD_ARMED.set(false);
        snapshotHoldFromId = Long.MAX_VALUE;
        heldSnapshotCheckpointId = -1L;
        lastSnapshotCheckpointId = -1L;
    }

    /** Arms exactly one failure {@code extraWrites} rows from now. */
    public static void armAfter(int extraWrites) {
        failAtWriteCount = WRITE_COUNT.get() + Math.max(extraWrites, 1);
        ARMED = true;
    }

    /** Number of rows written so far, across the failed job and its restored job. */
    public static int writeCount() {
        return WRITE_COUNT.get();
    }

    /**
     * Number of intentional failures this writer threw since the last {@link #reset()}. A test that
     * arms the fixture can use it to prove that the failure it expected is the one that ended the
     * job, instead of accepting any startup or connector failure as the same outcome.
     */
    public static int injectedFailureCount() {
        return INJECTED_FAILURES.get();
    }

    /**
     * Arms the gate so that the {@code snapshotState} call of {@code fromCheckpointId} or a later
     * checkpoint parks here.
     *
     * <p>Used by the restore phase with the id of the destination's <em>second</em> checkpoint: the
     * first checkpoint then completes normally and stays the destination's latest completed
     * checkpoint while the test reads and asserts it, because the next one cannot complete. Without
     * that boundary a from-scratch restore could complete further checkpoints before the observer
     * looks, which is exactly the failure mode the checkpoint-id assertion must catch. Targeting an
     * id instead of "the next call" keeps the fixture from parking a checkpoint whose id the test
     * has not reasoned about.
     */
    public static void armSnapshotHold(long fromCheckpointId) {
        SNAPSHOT_HOLD_RELEASE.set(false);
        SNAPSHOT_HOLDING.set(false);
        heldSnapshotCheckpointId = -1L;
        snapshotHoldFromId = fromCheckpointId;
        SNAPSHOT_HOLD_ARMED.set(true);
    }

    /** Waits until a snapshot armed by {@link #armSnapshotHold()} is parked in the sink. */
    public static boolean awaitSnapshotHeld(long timeout, TimeUnit unit) {
        long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
        while (System.nanoTime() < deadlineNanos) {
            if (SNAPSHOT_HOLDING.get()) {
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

    /** Checkpoint id of the parked snapshot, or {@code -1} when none is parked. */
    public static long heldSnapshotCheckpointId() {
        return heldSnapshotCheckpointId;
    }

    /** Highest checkpoint id that reached {@code snapshotState}, or {@code -1} for none. */
    public static long lastSnapshotCheckpointId() {
        return lastSnapshotCheckpointId;
    }

    /** Releases the parked {@code snapshotState} so the held checkpoint can complete. */
    public static void releaseSnapshotHold() {
        SNAPSHOT_HOLD_RELEASE.set(true);
    }

    @Override
    public void write(SeaTunnelRow element) {
        try {
            Thread.sleep(WRITE_DELAY_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("fail-once sink: interrupted while writing", e);
        }
        int written = WRITE_COUNT.incrementAndGet();
        if (ARMED && written >= failAtWriteCount) {
            ARMED = false;
            INJECTED_FAILURES.incrementAndGet();
            throw new IllegalStateException(
                    "fail-once sink: intentional write failure after " + written + " rows");
        }
    }

    @Override
    public List<Void> snapshotState(long checkpointId) {
        lastSnapshotCheckpointId = checkpointId;
        if (SNAPSHOT_HOLD_ARMED.get()
                && checkpointId >= snapshotHoldFromId
                && SNAPSHOT_HOLD_ARMED.compareAndSet(true, false)) {
            heldSnapshotCheckpointId = checkpointId;
            SNAPSHOT_HOLDING.set(true);
            try {
                long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(120L);
                while (!SNAPSHOT_HOLD_RELEASE.get() && System.nanoTime() < deadlineNanos) {
                    Thread.sleep(20L);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                SNAPSHOT_HOLDING.set(false);
            }
        }
        return Collections.emptyList();
    }

    @Override
    public Optional<Void> prepareCommit() {
        return Optional.empty();
    }

    @Override
    public void abortPrepare() {}

    @Override
    public void close() {}
}
