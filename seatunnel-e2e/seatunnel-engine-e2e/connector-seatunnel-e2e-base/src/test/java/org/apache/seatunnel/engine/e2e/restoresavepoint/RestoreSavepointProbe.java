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

package org.apache.seatunnel.engine.e2e.restoresavepoint;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Static observation surface shared by the test-only probe sink and {@link
 * SavepointAfterPipelineRestoreIT}.
 *
 * <p>The Zeta cluster of the engine E2E tests runs inside the test JVM, so the sink implementation
 * can publish exactly what the engine did to every writer generation instead of inferring it from
 * timings: which checkpoint a restored writer was handed, which states every checkpoint snapshot
 * captured, and when the injected failure fired. A generation is one writer lifecycle: generation 1
 * is the initial deployment, generation 2 is the in-place restore after the injected failure and
 * generation 3 is the writer of the job restored from the savepoint.
 *
 * <p>All records are append-only and copied on read so the test thread never observes a partially
 * mutated list while a task thread appends to it.
 */
public final class RestoreSavepointProbe {

    private static final ConcurrentMap<String, Recorder> RECORDERS = new ConcurrentHashMap<>();

    private RestoreSavepointProbe() {}

    public static Recorder recorder(String key) {
        return RECORDERS.computeIfAbsent(key, Recorder::new);
    }

    public static void remove(String key) {
        RECORDERS.remove(key);
    }

    /** Per-test observation surface; the probe key isolates concurrent test classes. */
    public static final class Recorder {

        private final String key;
        private final AtomicInteger generations = new AtomicInteger();
        private final AtomicBoolean armed = new AtomicBoolean();
        private final AtomicLong failedRows = new AtomicLong(-1L);
        private final AtomicLong failedSnapshotId = new AtomicLong(-1L);
        private final AtomicInteger failedGeneration = new AtomicInteger(-1);
        private final AtomicLong currentRows = new AtomicLong();
        private final List<OpenRecord> opens = Collections.synchronizedList(new ArrayList<>());
        private final List<SnapshotRecord> snapshots =
                Collections.synchronizedList(new ArrayList<>());

        Recorder(String key) {
            this.key = key;
        }

        /** Allocates the generation of the writer that is about to be created. */
        public int nextGeneration() {
            return generations.incrementAndGet();
        }

        public void recordOpen(int generation, long restoredCheckpointId, long restoredRows) {
            opens.add(
                    new OpenRecord(
                            generation, restoredCheckpointId, restoredRows, System.nanoTime()));
            currentRows.set(restoredRows);
        }

        public void recordSnapshot(int generation, long checkpointId, long rows) {
            snapshots.add(new SnapshotRecord(generation, checkpointId, rows, System.nanoTime()));
        }

        public void updateRows(long rows) {
            currentRows.set(rows);
        }

        /** Arms the one-shot failure, which fires on the next accepted row. */
        public void arm() {
            armed.set(true);
        }

        /**
         * Records the injected failure.
         *
         * <p>The writer calls this from its own {@code write} call, so it also freezes the snapshot
         * boundary of the failing generation at the moment the failure fires: every snapshot this
         * generation recorded before the failure is already in the log, and no snapshot of that
         * generation can be recorded afterwards because the task dies with this call. A restore
         * point selected later therefore cannot be above that cursor without coming from state this
         * writer never produced. Sampling the cursor on the test thread before arming instead would
         * let an unrelated periodic checkpoint slip in between the sample and the failure.
         *
         * @param generation the writer generation that raises the failure
         * @param rows the row counter the failing writer holds
         * @return {@code true} exactly once, for the write call that must fail the attempt
         */
        public boolean markFailure(int generation, long rows) {
            if (armed.compareAndSet(true, false)) {
                failedSnapshotId.set(lastSnapshotId(generation));
                failedGeneration.set(generation);
                // Published last: a test thread that observes hasFailed() also observes the cursor.
                failedRows.set(rows);
                return true;
            }
            return false;
        }

        public boolean hasFailed() {
            return failedRows.get() >= 0L;
        }

        public long failedRows() {
            return failedRows.get();
        }

        /** The last snapshot the failed generation recorded, or {@code -1} if it recorded none. */
        public long failedSnapshotId() {
            return failedSnapshotId.get();
        }

        /** The writer generation that took the injected failure. */
        public int failedGeneration() {
            return failedGeneration.get();
        }

        private long lastSnapshotId(int generation) {
            long cursor = -1L;
            for (SnapshotRecord snapshot : snapshots()) {
                if (snapshot.getGeneration() == generation) {
                    cursor = Math.max(cursor, snapshot.getCheckpointId());
                }
            }
            return cursor;
        }

        public long currentRows() {
            return currentRows.get();
        }

        public int openCount() {
            return opens.size();
        }

        public List<OpenRecord> opens() {
            synchronized (opens) {
                return new ArrayList<>(opens);
            }
        }

        public List<SnapshotRecord> snapshots() {
            synchronized (snapshots) {
                return new ArrayList<>(snapshots);
            }
        }

        public List<SnapshotRecord> snapshotsOfGeneration(int generation) {
            List<SnapshotRecord> result = new ArrayList<>();
            for (SnapshotRecord snapshot : snapshots()) {
                if (snapshot.getGeneration() == generation) {
                    result.add(snapshot);
                }
            }
            return result;
        }

        /** Returns the snapshot recorded for {@code checkpointId}, or {@code null}. */
        public SnapshotRecord snapshot(long checkpointId) {
            for (SnapshotRecord snapshot : snapshots()) {
                if (snapshot.getCheckpointId() == checkpointId) {
                    return snapshot;
                }
            }
            return null;
        }

        @Override
        public String toString() {
            return "Recorder{key="
                    + key
                    + ", opens="
                    + opens()
                    + ", snapshots="
                    + snapshots()
                    + ", failedRows="
                    + failedRows.get()
                    + ", failedGeneration="
                    + failedGeneration.get()
                    + ", failedSnapshotId="
                    + failedSnapshotId.get()
                    + "}";
        }
    }

    /** One writer creation: either a fresh deployment ({@code -1}) or a restored writer. */
    public static final class OpenRecord {

        private final int generation;
        private final long restoredCheckpointId;
        private final long restoredRows;
        private final long timestampNanos;

        OpenRecord(
                int generation, long restoredCheckpointId, long restoredRows, long timestampNanos) {
            this.generation = generation;
            this.restoredCheckpointId = restoredCheckpointId;
            this.restoredRows = restoredRows;
            this.timestampNanos = timestampNanos;
        }

        public int getGeneration() {
            return generation;
        }

        public long getRestoredCheckpointId() {
            return restoredCheckpointId;
        }

        public long getRestoredRows() {
            return restoredRows;
        }

        public long getTimestampNanos() {
            return timestampNanos;
        }

        @Override
        public String toString() {
            return "generation="
                    + generation
                    + ", restoredCheckpointId="
                    + restoredCheckpointId
                    + ", restoredRows="
                    + restoredRows;
        }
    }

    /** One {@code SinkWriter#snapshotState} call, tagged with the writer generation. */
    public static final class SnapshotRecord {

        private final int generation;
        private final long checkpointId;
        private final long rows;
        private final long timestampNanos;

        SnapshotRecord(int generation, long checkpointId, long rows, long timestampNanos) {
            this.generation = generation;
            this.checkpointId = checkpointId;
            this.rows = rows;
            this.timestampNanos = timestampNanos;
        }

        public int getGeneration() {
            return generation;
        }

        public long getCheckpointId() {
            return checkpointId;
        }

        public long getRows() {
            return rows;
        }

        public long getTimestampNanos() {
            return timestampNanos;
        }

        @Override
        public String toString() {
            return "generation=" + generation + ", checkpointId=" + checkpointId + ", rows=" + rows;
        }
    }
}
