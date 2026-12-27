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

package org.apache.seatunnel.engine.e2e.pendingrestore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-JVM observation point shared by {@code SavepointRestorePendingFailoverIT} and its test-only
 * sink.
 *
 * <p>The sink writer runs inside an engine task thread and is destroyed when the task stops, so it
 * cannot keep any state that the test could read after the job has been stopped with a savepoint.
 * Every writer reports what happened to it into this static registry instead: whether it was
 * created from scratch or re-created from a checkpoint state, which rows count that state carried,
 * and which checkpoint ids it snapshotted. Keying by a per-run probe key keeps the recorder
 * isolated even if several test runs share one JVM.
 *
 * <p>The distinction between a writer that was <em>created</em> and one that was <em>restored</em>
 * is the central assertion of the test: a savepoint restore that lost its intent across a master
 * failover still produces a running job, but the sink is created fresh and the rows count starts
 * from zero again, which would silently replay the source.
 *
 * <p>The recorder also tracks the offset carried by every row the writer consumes. The row counter
 * alone cannot tell a restored writer that resumed its input from a writer that replays the input
 * from the beginning of the split: both just keep incrementing. The offsets of the deterministic
 * sequence fixture can, because a reader that lost its saved position re-emits offsets below the
 * savepoint boundary while a resumed reader continues above it.
 */
public final class PendingRestoreProbe {

    private static final Map<String, Recorder> RECORDERS = new ConcurrentHashMap<>();

    private PendingRestoreProbe() {}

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

        private final AtomicInteger createCount = new AtomicInteger();
        private final AtomicInteger restoreCount = new AtomicInteger();
        private final List<Long> restoredRows = new CopyOnWriteArrayList<>();
        private final List<Snapshot> snapshots = new CopyOnWriteArrayList<>();
        private final AtomicLong liveRows = new AtomicLong();

        /** Offsets consumed by the writer that was created from scratch. */
        private final AtomicInteger createdOffsetCount = new AtomicInteger();

        private final AtomicLong lastCreatedOffset = new AtomicLong(Long.MIN_VALUE);

        /** Offsets consumed by the writer that was re-created from the savepoint state. */
        private final AtomicInteger restoredOffsetCount = new AtomicInteger();

        private final AtomicLong firstRestoredOffset = new AtomicLong(Long.MIN_VALUE);
        private final AtomicLong minRestoredOffset = new AtomicLong(Long.MAX_VALUE);
        private final AtomicLong lastRestoredOffset = new AtomicLong(Long.MIN_VALUE);

        /** Records a writer that the engine created from scratch. */
        void recordCreate() {
            liveRows.set(0L);
            createCount.incrementAndGet();
        }

        /** Records a writer re-created from a checkpoint state, with the rows count it carried. */
        void recordRestore(long rows) {
            restoredRows.add(rows);
            liveRows.set(rows);
            restoreCount.incrementAndGet();
        }

        /** Records the rows the current writer has consumed so far. */
        void updateRows(long rows) {
            liveRows.set(rows);
        }

        /** Records one checkpoint snapshot of the given writer. */
        void recordSnapshot(long checkpointId, long rows) {
            snapshots.add(new Snapshot(checkpointId, rows));
        }

        /** Records the source offset carried by a row consumed by the created writer. */
        void observeCreatedOffset(long offset) {
            createdOffsetCount.incrementAndGet();
            lastCreatedOffset.set(offset);
        }

        /**
         * Records the source offset carried by a row consumed by the restored writer, keeping the
         * first and the lowest offset so the test can tell a resumed reader from one that replays
         * rows from before the savepoint.
         */
        void observeRestoredOffset(long offset) {
            restoredOffsetCount.incrementAndGet();
            firstRestoredOffset.compareAndSet(Long.MIN_VALUE, offset);
            minRestoredOffset.accumulateAndGet(offset, Math::min);
            lastRestoredOffset.set(offset);
        }

        public int openCount() {
            return createCount.get() + restoreCount.get();
        }

        public int createCount() {
            return createCount.get();
        }

        public int restoreCount() {
            return restoreCount.get();
        }

        public long currentRows() {
            return liveRows.get();
        }

        public List<Long> restoredRows() {
            return Collections.unmodifiableList(new ArrayList<>(restoredRows));
        }

        public List<Snapshot> snapshots() {
            return Collections.unmodifiableList(new ArrayList<>(snapshots));
        }

        /** Number of rows the created writer consumed, i.e. how far the fixture source advanced. */
        public int createdOffsetCount() {
            return createdOffsetCount.get();
        }

        /** Offset of the last row the created writer consumed, or {@code -1} when it saw none. */
        public long lastCreatedOffset() {
            return lastCreatedOffset.get() == Long.MIN_VALUE ? -1L : lastCreatedOffset.get();
        }

        /** Number of rows the restored writer consumed so far. */
        public int restoredOffsetCount() {
            return restoredOffsetCount.get();
        }

        /** Offset of the first row the restored writer consumed, or {@code -1} when it saw none. */
        public long firstRestoredOffset() {
            return firstRestoredOffset.get() == Long.MIN_VALUE ? -1L : firstRestoredOffset.get();
        }

        /** Lowest offset the restored writer consumed, or {@code -1} when it saw none. */
        public long minRestoredOffset() {
            return minRestoredOffset.get() == Long.MAX_VALUE ? -1L : minRestoredOffset.get();
        }

        /** Offset of the last row the restored writer consumed, or {@code -1} when it saw none. */
        public long lastRestoredOffset() {
            return lastRestoredOffset.get() == Long.MIN_VALUE ? -1L : lastRestoredOffset.get();
        }

        /**
         * The rows count of the newest snapshot, i.e. the writer state the last completed
         * checkpoint (the savepoint) carried for this probe.
         */
        public long latestSnapshotRows() {
            return snapshots.isEmpty() ? -1L : snapshots.get(snapshots.size() - 1).getRows();
        }
    }
}
