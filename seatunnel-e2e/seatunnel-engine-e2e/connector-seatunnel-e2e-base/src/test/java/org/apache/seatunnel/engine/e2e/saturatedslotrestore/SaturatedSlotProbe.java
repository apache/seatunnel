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

package org.apache.seatunnel.engine.e2e.saturatedslotrestore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-JVM observation point shared by the test and the test-only sink of {@code
 * SaturatedSlotPoolRestoreIT}.
 *
 * <p>The sink writer runs inside the engine's task thread and cannot keep any state that survives a
 * task restart, so it reports the events the test needs into this static registry: every writer
 * open (with the number of rows restored from the checkpoint, if any), every checkpoint snapshot,
 * and the injected failure. Keying by a per-run probe key keeps the recorder isolated even if
 * several test runs share one JVM.
 */
public final class SaturatedSlotProbe {

    private static final Map<String, Recorder> RECORDERS = new ConcurrentHashMap<>();

    private SaturatedSlotProbe() {}

    public static Recorder recorder(String probeKey) {
        return RECORDERS.computeIfAbsent(probeKey, key -> new Recorder());
    }

    public static void remove(String probeKey) {
        RECORDERS.remove(probeKey);
    }

    /** One checkpoint snapshot reported by a writer. */
    public static final class Snapshot {
        private final long checkpointId;
        private final long rows;

        Snapshot(long checkpointId, long rows) {
            this.checkpointId = checkpointId;
            this.rows = rows;
        }

        public long getCheckpointId() {
            return checkpointId;
        }

        public long getRows() {
            return rows;
        }

        @Override
        public String toString() {
            return "Snapshot{checkpointId=" + checkpointId + ", rows=" + rows + '}';
        }
    }

    /** Thread-safe event recorder for one probe key. */
    public static final class Recorder {

        private final AtomicInteger openCount = new AtomicInteger();
        private final List<Long> restoredRows = new CopyOnWriteArrayList<>();
        private final List<Snapshot> snapshots = new CopyOnWriteArrayList<>();
        private final List<Long> failures = new CopyOnWriteArrayList<>();
        private final List<Integer> snapshotCountsAtFailure = new CopyOnWriteArrayList<>();
        private final AtomicBoolean armed = new AtomicBoolean(false);
        private final AtomicBoolean failedOnce = new AtomicBoolean(false);
        private final AtomicLong liveRows = new AtomicLong();

        /** Records a writer open together with the rows restored from the checkpoint. */
        void recordOpen(long rows) {
            restoredRows.add(rows);
            liveRows.set(rows);
            openCount.incrementAndGet();
        }

        /** Records the rows the current writer has consumed so far. */
        void updateRows(long rows) {
            liveRows.set(rows);
        }

        public long currentRows() {
            return liveRows.get();
        }

        /** Records one checkpoint snapshot of the given writer. */
        void recordSnapshot(long checkpointId, long rows) {
            snapshots.add(new Snapshot(checkpointId, rows));
        }

        /**
         * Records the rows a writer had written when it threw the injected failure, together with
         * the number of snapshots taken up to that instant.
         */
        void recordFailure(long rows) {
            snapshotCountsAtFailure.add(snapshots.size());
            failures.add(rows);
        }

        /** Arms the injected failure for the next write. */
        public void arm() {
            failedOnce.set(false);
            armed.set(true);
        }

        public boolean isArmed() {
            return armed.get();
        }

        /**
         * Returns true exactly once after {@link #arm()}: the writer that wins the race injects the
         * failure, every other/subsequent writer keeps writing normally.
         */
        boolean markFailureInjected() {
            return armed.get() && failedOnce.compareAndSet(false, true);
        }

        public int openCount() {
            return openCount.get();
        }

        public List<Long> restoredRows() {
            return Collections.unmodifiableList(new ArrayList<>(restoredRows));
        }

        public List<Snapshot> snapshots() {
            return Collections.unmodifiableList(new ArrayList<>(snapshots));
        }

        public List<Long> failures() {
            return Collections.unmodifiableList(new ArrayList<>(failures));
        }

        /**
         * The snapshots taken at or before the injected failure. Only those can be the recovery
         * point of the restored pipeline; a checkpoint that completed later cannot exist.
         */
        public List<Snapshot> snapshotsBeforeFailure() {
            if (failures.isEmpty()) {
                return Collections.emptyList();
            }
            int count = Math.min(snapshotCountsAtFailure.get(0), snapshots.size());
            return Collections.unmodifiableList(new ArrayList<>(snapshots.subList(0, count)));
        }
    }
}
