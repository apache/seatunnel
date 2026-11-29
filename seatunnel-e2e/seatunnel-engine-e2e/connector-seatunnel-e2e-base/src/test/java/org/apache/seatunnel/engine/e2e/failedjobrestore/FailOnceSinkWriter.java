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

import java.util.Optional;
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
    private static volatile boolean ARMED = false;
    private static volatile int failAtWriteCount = Integer.MAX_VALUE;

    /** Clears the counters and disarms the failure; called before the first job submission. */
    public static void reset() {
        WRITE_COUNT.set(0);
        ARMED = false;
        failAtWriteCount = Integer.MAX_VALUE;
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
            throw new IllegalStateException(
                    "fail-once sink: intentional write failure after " + written + " rows");
        }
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
