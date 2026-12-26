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

package org.apache.seatunnel.engine.e2e.workerloss;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Writer of {@link CheckpointHoldSink}.
 *
 * <p>Rows are counted and reported as the checkpoint state, and one armed snapshot parks inside
 * {@link #snapshotState(long)} so the test can remove the worker that hosts the task group while
 * the checkpoint is genuinely in flight. The static counters make the post-recovery deployment
 * observable from the test thread, which runs in the same JVM as the in-process Zeta cluster.
 */
public class CheckpointHoldSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Long> {

    private static final AtomicInteger WRITER_CREATIONS = new AtomicInteger();
    private static final AtomicInteger ROWS_WRITTEN = new AtomicInteger();
    private static final AtomicInteger RESTORED_ROWS = new AtomicInteger();
    private static final AtomicInteger RESTORE_CALLS = new AtomicInteger();
    private static final AtomicBoolean HOLD_ARMED = new AtomicBoolean(false);
    private static final AtomicBoolean HOLD_ENTERED = new AtomicBoolean(false);
    private static volatile CountDownLatch holdRelease = new CountDownLatch(1);

    private long rows;

    public CheckpointHoldSinkWriter(long restoredRows, boolean restore) {
        WRITER_CREATIONS.incrementAndGet();
        this.rows = restoredRows;
        if (restore) {
            RESTORE_CALLS.incrementAndGet();
            RESTORED_ROWS.set((int) restoredRows);
        }
    }

    /** Clears every counter and re-arms the checkpoint gate. */
    public static void reset() {
        WRITER_CREATIONS.set(0);
        ROWS_WRITTEN.set(0);
        RESTORED_ROWS.set(0);
        RESTORE_CALLS.set(0);
        HOLD_ENTERED.set(false);
        HOLD_ARMED.set(false);
        holdRelease = new CountDownLatch(1);
    }

    /** Arms the gate so the next snapshot parks until the worker is removed. */
    public static void armSnapshotHold() {
        HOLD_ENTERED.set(false);
        HOLD_ARMED.set(true);
    }

    /**
     * Stops a later snapshot from parking without releasing the parked one. Used once the test has
     * observed the in-flight checkpoint: the parked snapshot must stay parked until the worker is
     * removed, otherwise the checkpoint could still complete before the worker disappears.
     */
    public static void disarmSnapshotHold() {
        HOLD_ARMED.set(false);
    }

    /** Releases the parked snapshot after the worker has been removed. */
    public static void releaseSnapshotHold() {
        holdRelease.countDown();
    }

    /** Waits until the armed writer is parked inside {@code snapshotState}. */
    public static boolean awaitSnapshotHoldEntered(long timeout, TimeUnit unit)
            throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (System.nanoTime() < deadline) {
            if (HOLD_ENTERED.get()) {
                return true;
            }
            Thread.sleep(20L);
        }
        return false;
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
    }

    @Override
    public List<Long> snapshotState(long checkpointId) {
        if (HOLD_ARMED.compareAndSet(true, false)) {
            HOLD_ENTERED.set(true);
            awaitRelease();
        }
        return Collections.singletonList(rows);
    }

    /**
     * Parks the snapshot until the test releases it. The task service interrupts its threads while
     * the worker shuts down, so an interrupt is swallowed here on purpose: the whole point of this
     * fixture is that the checkpoint owned the task's state before the worker went away, and
     * letting the snapshot return during shutdown would let the engine finish the checkpoint the
     * test wants to interrupt.
     */
    private void awaitRelease() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120L);
        boolean interrupted = false;
        while (System.nanoTime() < deadline) {
            try {
                if (holdRelease.await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                    break;
                }
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {}
}
