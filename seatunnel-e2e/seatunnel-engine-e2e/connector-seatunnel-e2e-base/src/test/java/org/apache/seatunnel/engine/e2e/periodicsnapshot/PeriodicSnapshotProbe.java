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

package org.apache.seatunnel.engine.e2e.periodicsnapshot;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-JVM observation point shared by {@code PeriodicCheckpointSnapshotFailureIT} and its test-only
 * sink.
 *
 * <p>The sink writer runs inside the engine's task thread, so it cannot keep state across the task
 * restart the test triggers. Every event the test needs is therefore reported here: writer
 * creations, checkpoint snapshots with the row counter of each checkpoint, restore attempts with
 * the row counter handed back by the engine, the injected snapshot failure and the rows the current
 * writer has consumed. Keying the recorder by a probe key keeps several runs in one JVM isolated.
 */
public final class PeriodicSnapshotProbe {

    /**
     * Failure text the fixture throws from {@code snapshotState}; the test only needs it to explain
     * the injected condition in logs and assertions.
     */
    public static final String SNAPSHOT_FAILURE_MESSAGE =
            "Injected failure while snapshotting a periodic checkpoint";

    private static final Map<String, Recorder> RECORDERS = new ConcurrentHashMap<>();

    private PeriodicSnapshotProbe() {}

    public static Recorder recorder(String probeKey) {
        return RECORDERS.computeIfAbsent(probeKey, key -> new Recorder());
    }

    public static void reset(String probeKey) {
        RECORDERS.put(probeKey, new Recorder());
    }

    public static void remove(String probeKey) {
        RECORDERS.remove(probeKey);
    }

    /** Thread-safe event recorder for one probe key. */
    public static final class Recorder {

        private final AtomicInteger writerCreations = new AtomicInteger();
        private final AtomicInteger restoreAttempts = new AtomicInteger();
        private final AtomicLong restoredRows = new AtomicLong(-1L);
        private final AtomicLong liveRows = new AtomicLong();
        private final AtomicLong failureCheckpointId = new AtomicLong(-1L);
        private final AtomicLong failureRows = new AtomicLong(-1L);
        private final AtomicBoolean snapshotFailureArmed = new AtomicBoolean(false);
        private final Map<Long, Long> snapshotRows = new ConcurrentHashMap<>();

        /** Records a fresh {@code createWriter} call (a deployment, not a restore). */
        public void recordWriterCreation() {
            writerCreations.incrementAndGet();
        }

        public int writerCreations() {
            return writerCreations.get();
        }

        /** Records the writer's row counter when it snapshots the given checkpoint. */
        public void recordSnapshot(long checkpointId, long rows) {
            snapshotRows.put(checkpointId, rows);
            liveRows.set(rows);
        }

        /** Records the writer's row counter after every consumed row. */
        public void recordLiveRows(long rows) {
            liveRows.set(rows);
        }

        public long liveRows() {
            return liveRows.get();
        }

        /** Arms the failure for exactly one snapshot. */
        public void armSnapshotFailure() {
            snapshotFailureArmed.set(true);
        }

        public boolean isSnapshotFailureArmed() {
            return snapshotFailureArmed.get();
        }

        /**
         * Returns true exactly once after {@link #armSnapshotFailure()}: the writer that snapshots
         * next injects the failure, and every later snapshot succeeds again.
         */
        public boolean markSnapshotFailureInjected() {
            return snapshotFailureArmed.compareAndSet(true, false);
        }

        /** Records which checkpoint and row counter failed the snapshot. */
        public void recordFailure(long checkpointId, long rows) {
            failureCheckpointId.set(checkpointId);
            failureRows.set(rows);
            liveRows.set(rows);
        }

        public long failureCheckpointId() {
            return failureCheckpointId.get();
        }

        public long failureRows() {
            return failureRows.get();
        }

        /** Records a {@code restoreWriter} call and the row counter the engine handed back. */
        public void recordRestore(long rows) {
            restoredRows.set(rows);
            liveRows.set(rows);
            restoreAttempts.incrementAndGet();
        }

        public int restoreAttempts() {
            return restoreAttempts.get();
        }

        public long restoredRows() {
            return restoredRows.get();
        }

        /** Immutable copy of the recorded snapshot row counters, keyed by checkpoint id. */
        public Map<Long, Long> snapshotRows() {
            return new HashMap<>(snapshotRows);
        }

        public Long snapshotRows(long checkpointId) {
            return snapshotRows.get(checkpointId);
        }
    }
}
