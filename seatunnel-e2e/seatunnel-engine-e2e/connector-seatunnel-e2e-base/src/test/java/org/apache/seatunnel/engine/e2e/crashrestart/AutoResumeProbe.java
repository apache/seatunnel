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

package org.apache.seatunnel.engine.e2e.crashrestart;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Static observation surface shared by the test-only probe sink and {@link
 * org.apache.seatunnel.engine.e2e.CrashRestartAutoResumeIT}.
 *
 * <p>The Zeta cluster of the engine E2E tests runs inside the test JVM and the probe classes stay
 * loaded across a full cluster restart, so the sink can publish exactly what the engine did to
 * every writer generation without inferring anything from timings. A generation is one writer
 * lifecycle: generation 1 is the writer of the original deployment and generation 2 is the writer
 * the auto-restored job is handed after the cluster crash restart. Because the recorder outlives
 * the Hazelcast members, the restored generation is observable even though the cluster that
 * deployed generation 1 no longer exists.
 *
 * <p>All records are append-only and copied on read so the test thread never observes a partially
 * mutated list while a task thread appends to it.
 */
public final class AutoResumeProbe {

    private static final ConcurrentMap<String, Recorder> RECORDERS = new ConcurrentHashMap<>();

    private AutoResumeProbe() {}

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

        /** Returns the open record of {@code generation}, or {@code null}. */
        public OpenRecord open(int generation) {
            for (OpenRecord open : opens()) {
                if (open.getGeneration() == generation) {
                    return open;
                }
            }
            return null;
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
                    + snapshots().size()
                    + ", currentRows="
                    + currentRows.get()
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
