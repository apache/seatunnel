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

package org.apache.seatunnel.engine.e2e.restoremetrics;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Test-side bookkeeping of the {@link RestoreMetricsProbeSink} writers of one job.
 *
 * <p>The probe is written for the case where a pipeline is restored after a task failure: the first
 * writer fails on purpose after a fixed number of rows, every later writer of the same sink label
 * runs normally. The test reads these counters to know <em>when</em> the first attempt failed and
 * <em>when</em> the restored attempt was deployed, without having to parse engine logs.
 *
 * <p>The probe also owns the observation gate of the restored attempt. The replacement writer parks
 * itself before its next successful write once it has written {@link #PARK_AFTER_ROWS} rows, so the
 * row count of the restored attempt cannot run away from the test while the metrics are being read.
 * The test waits for that gate acknowledgment, reads the metrics while the writer is held, and only
 * then releases the writer. All waits are bounded and the release is idempotent, so every cleanup
 * path can free the writer without first checking whether it ever parked.
 */
public final class RestoreMetricsProbe {

    /**
     * Ordinal of the writer the engine deploys for the restored attempt. The first writer of a
     * label fails on purpose, so the second one is its replacement.
     */
    public static final int RESTORED_WRITER_ORDINAL = 2;

    /**
     * Number of rows the restored attempt writes before its writer parks. The writer holds before
     * its next successful write, so the held attempt has exactly this many written rows.
     */
    public static final int PARK_AFTER_ROWS = 10;

    /**
     * Upper bound for the test to release a parked writer. The bound is a safety net for a test
     * that dies without running its cleanup, so a parked writer fails its own task instead of
     * blocking the task thread forever.
     */
    public static final long WRITER_PARK_TIMEOUT_MS = TimeUnit.MINUTES.toMillis(2);

    private static final Map<String, SinkState> STATES = new ConcurrentHashMap<>();

    private RestoreMetricsProbe() {}

    public static SinkState of(String label) {
        return STATES.computeIfAbsent(label, key -> new SinkState());
    }

    /** Clears all counters; called before each test so runs cannot influence each other. */
    public static void reset() {
        STATES.clear();
    }

    /** Counters of all writers that used one sink label. */
    public static final class SinkState {

        private final AtomicInteger writerOpenCount = new AtomicInteger();
        private final AtomicInteger failedAttemptCount = new AtomicInteger();
        private final AtomicBoolean failureAlreadyFired = new AtomicBoolean();

        private final AtomicInteger restoredWriterHeldRows = new AtomicInteger(-1);
        private final CountDownLatch restoredWriterParked = new CountDownLatch(1);
        private final CountDownLatch restoredWriterReleased = new CountDownLatch(1);

        /**
         * Registers a new writer of this label.
         *
         * @return the 1-based ordinal of the writer, so a writer can tell whether it belongs to the
         *     restored attempt
         */
        int writerOpened() {
            return writerOpenCount.incrementAndGet();
        }

        /**
         * Marks the one intentional failure of this label.
         *
         * @return true only for the first caller, so the restored attempt is never failed again
         */
        boolean fireFailureOnce() {
            if (failureAlreadyFired.compareAndSet(false, true)) {
                failedAttemptCount.incrementAndGet();
                return true;
            }
            return false;
        }

        /**
         * Parks the writer of the restored attempt until the test releases it.
         *
         * <p>Called from the writer thread before a successful write, so the engine has already
         * created the writer and its metrics context: parking here cannot prevent metrics
         * initialisation. The first call wins and later calls return immediately.
         *
         * @param rowsWritten rows this writer has already written successfully
         * @throws IOException when the test does not release the writer within {@link
         *     #WRITER_PARK_TIMEOUT_MS}
         */
        void parkRestoredWriter(int rowsWritten) throws IOException {
            if (!restoredWriterHeldRows.compareAndSet(-1, rowsWritten)) {
                return;
            }
            restoredWriterParked.countDown();
            try {
                if (!restoredWriterReleased.await(WRITER_PARK_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                    throw new IOException(
                            String.format(
                                    "The restored attempt's sink writer was still parked at %s "
                                            + "written rows %s ms after it parked, because the "
                                            + "test never released the observation gate",
                                    rowsWritten, WRITER_PARK_TIMEOUT_MS));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(
                        "Interrupted while the restored attempt's sink writer was parked at "
                                + rowsWritten
                                + " written rows",
                        e);
            }
        }

        /**
         * Waits until the restored attempt's writer parked itself.
         *
         * @param timeoutMs upper bound of the wait
         * @return true when the writer parked, false when the bound expired first
         */
        public boolean awaitRestoredWriterParked(long timeoutMs) throws InterruptedException {
            return restoredWriterParked.await(timeoutMs, TimeUnit.MILLISECONDS);
        }

        /**
         * Written rows of the restored attempt while its writer is held, or -1 when it never
         * parked.
         */
        public int restoredWriterHeldRows() {
            return restoredWriterHeldRows.get();
        }

        /** Releases the parked writer; safe to call when it never parked. */
        public void releaseRestoredWriter() {
            restoredWriterReleased.countDown();
        }

        /** Number of writer instances opened so far; 2 means the pipeline was restored. */
        public int writerOpenCount() {
            return writerOpenCount.get();
        }

        /** Number of intentional failures fired so far. */
        public int failedAttemptCount() {
            return failedAttemptCount.get();
        }
    }
}
