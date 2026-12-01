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

        /**
         * The rows count of the newest snapshot, i.e. the writer state the last completed
         * checkpoint (the savepoint) carried for this probe.
         */
        public long latestSnapshotRows() {
            return snapshots.isEmpty() ? -1L : snapshots.get(snapshots.size() - 1).getRows();
        }
    }
}
