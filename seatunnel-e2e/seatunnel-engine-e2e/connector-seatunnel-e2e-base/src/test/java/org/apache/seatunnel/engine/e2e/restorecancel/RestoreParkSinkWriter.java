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

package org.apache.seatunnel.engine.e2e.restorecancel;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Writer of {@link RestoreParkSink}.
 *
 * <p>Rows are counted and reported, and a restored writer can park inside {@code restoreWriter}
 * until the test releases it, so a cancel can be issued while the engine is replaying savepoint
 * state into a freshly deployed pipeline.
 */
public class RestoreParkSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Long> {

    private static final AtomicInteger WRITER_CREATIONS = new AtomicInteger();
    private static final AtomicInteger ROWS_WRITTEN = new AtomicInteger();
    private static final AtomicInteger RESTORED_ROWS = new AtomicInteger();
    private static final AtomicInteger RESTORE_CALLS = new AtomicInteger();
    private static final AtomicBoolean PARK_ARMED = new AtomicBoolean(false);
    private static final AtomicBoolean PARK_ENTERED = new AtomicBoolean(false);
    private static final AtomicBoolean PARKED = new AtomicBoolean(false);

    /**
     * Gate of the current arm. It is replaced by {@link #armRestorePark()} for every restore,
     * because a latch can only be opened once: a single shared latch would already be open after
     * the first {@link #reset()} and every later park would return immediately.
     */
    private static volatile CountDownLatch parkGate = new CountDownLatch(0);

    /** How long a parked restored writer waits for the test before it resumes on its own. */
    private static final long PARK_TIMEOUT_SECONDS = 120L;

    private final int subtaskIndex;
    private long rows;

    public RestoreParkSinkWriter(int subtaskIndex, long restoredRows, boolean restore) {
        WRITER_CREATIONS.incrementAndGet();
        this.subtaskIndex = subtaskIndex;
        this.rows = restoredRows;
        if (restore) {
            RESTORE_CALLS.incrementAndGet();
            RESTORED_ROWS.set((int) restoredRows);
            if (PARK_ARMED.compareAndSet(true, false)) {
                parkRestore(parkGate);
            }
        }
    }

    /**
     * Parks the restored writer until the test opens the gate.
     *
     * <p>A cancel interrupts the task thread that is inside {@code restoreWriter}. The fixture
     * keeps parking through that interrupt, so the restore is still in progress while the test
     * waits for the cancel to reach the coordinator, and it clears the interrupt afterwards so the
     * cancelled task can still finish normally.
     */
    private static void parkRestore(CountDownLatch gate) {
        PARK_ENTERED.set(true);
        PARKED.set(true);
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(PARK_TIMEOUT_SECONDS);
            boolean interrupted = false;
            while (gate.getCount() > 0) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0L) {
                    break;
                }
                try {
                    gate.await(remaining, TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                // The cancel's interrupt must not leak into the rest of the cancelled task.
                Thread.interrupted();
            }
        } finally {
            PARKED.set(false);
        }
    }

    /** Whether a restored writer is currently parked inside {@code restoreWriter}. */
    public static boolean isRestoreParked() {
        return PARKED.get();
    }

    /** Clears every counter and disarms the restore gate. */
    public static void reset() {
        WRITER_CREATIONS.set(0);
        ROWS_WRITTEN.set(0);
        RESTORED_ROWS.set(0);
        RESTORE_CALLS.set(0);
        PARK_ENTERED.set(false);
        PARKED.set(false);
        PARK_ARMED.set(false);
        // Unblock a writer parked by a previous arm; the next arm installs a fresh closed gate.
        releasePark();
    }

    /** Arms the gate so the next {@code restoreWriter} parks until {@link #releasePark()}. */
    public static void armRestorePark() {
        parkGate = new CountDownLatch(1);
        PARK_ENTERED.set(false);
        PARK_ARMED.set(true);
    }

    /** Waits until the armed restored writer is parked inside {@code restoreWriter}. */
    public static boolean awaitRestoreParked(long timeout, TimeUnit unit)
            throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (System.nanoTime() < deadline) {
            if (PARK_ENTERED.get()) {
                return true;
            }
            Thread.sleep(20L);
        }
        return false;
    }

    /** Releases the armed restore gate. */
    public static void releasePark() {
        parkGate.countDown();
    }

    public static int writerCreations() {
        return WRITER_CREATIONS.get();
    }

    public static int rowsWritten() {
        return ROWS_WRITTEN.get();
    }

    /** Rows carried by the restored writer state, or 0 when no writer has been restored. */
    public static int restoredRows() {
        return RESTORED_ROWS.get();
    }

    public static int restoreCalls() {
        return RESTORE_CALLS.get();
    }

    @Override
    public void write(SeaTunnelRow element) {
        rows++;
        ROWS_WRITTEN.incrementAndGet();
        try {
            Thread.sleep(2L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public List<Long> snapshotState(long checkpointId) {
        return Collections.singletonList(rows);
    }

    @Override
    public void close() {}
}
