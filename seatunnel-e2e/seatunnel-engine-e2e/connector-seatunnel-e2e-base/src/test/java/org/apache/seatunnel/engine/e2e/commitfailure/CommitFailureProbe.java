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

package org.apache.seatunnel.engine.e2e.commitfailure;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-JVM observation point shared by {@code CheckpointCommitFailureRestoreIT} and its test-only
 * sink.
 *
 * <p>The writer and the aggregated committer run inside the engine's task threads, so they cannot
 * keep state across the task restart the test triggers. Every event the test needs is therefore
 * reported here: writer creations, the writer's consumed-row counter at every checkpoint snapshot,
 * every {@code commit} the aggregated committer was asked to perform, the injected one-shot commit
 * failure, every {@code restoreCommit} the restored committer received, and the row counter handed
 * back to the restored writer. Keying the recorder by a probe key keeps several runs in one JVM
 * isolated.
 */
public final class CommitFailureProbe {

    /**
     * Failure text the fixture throws from {@code SinkAggregatedCommitter#commit}; the test only
     * needs it to explain the injected condition in logs and assertions.
     */
    public static final String COMMIT_FAILURE_MESSAGE =
            "Injected failure while committing the aggregated commit info of a completed checkpoint";

    private static final Map<String, Recorder> RECORDERS = new ConcurrentHashMap<>();

    private CommitFailureProbe() {}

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
        private final AtomicLong failureRows = new AtomicLong(-1L);
        private final AtomicBoolean commitFailureArmed = new AtomicBoolean(false);
        private final Map<Long, Long> snapshotRows = new ConcurrentHashMap<>();
        private final List<Long> committedRows = new ArrayList<>();
        private final List<Long> restoredCommitRows = new ArrayList<>();
        private volatile List<Long> committedRowsAtRestore = new ArrayList<>();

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

        /** Arms the failure for exactly one aggregated commit. */
        public void armCommitFailure() {
            commitFailureArmed.set(true);
        }

        /**
         * Returns true exactly once after {@link #armCommitFailure()}: the commit that runs next
         * injects the failure, and every later commit succeeds again.
         */
        public boolean markCommitFailureInjected() {
            return commitFailureArmed.compareAndSet(true, false);
        }

        /** Records every aggregated commit the committer was asked to perform. */
        public synchronized void recordCommit(long rows) {
            committedRows.add(rows);
        }

        public synchronized List<Long> committedRows() {
            return new ArrayList<>(committedRows);
        }

        /** Records the row counter carried by the commit that failed. */
        public void recordCommitFailure(long rows) {
            failureRows.set(rows);
            liveRows.set(rows);
        }

        public long failureRows() {
            return failureRows.get();
        }

        /** Records the row counter of an aggregated commit info handed to {@code restoreCommit}. */
        public synchronized void recordRestoreCommit(long rows) {
            restoredCommitRows.add(rows);
        }

        public synchronized List<Long> restoredCommitRows() {
            return new ArrayList<>(restoredCommitRows);
        }

        /** Records a {@code restoreWriter} call and the row counter the engine handed back. */
        public void recordRestore(long rows) {
            committedRowsAtRestore = committedRows();
            restoredRows.set(rows);
            liveRows.set(rows);
            restoreAttempts.incrementAndGet();
        }

        /** The commits the committer had been asked to perform when the writer was restored. */
        public List<Long> committedRowsAtRestore() {
            return new ArrayList<>(committedRowsAtRestore);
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
