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
package org.apache.seatunnel.engine.e2e.finalcheckpointcancel;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Process-wide registry of the test-only final-checkpoint hold sink.
 *
 * <p>The sink runs inside the engine's task class loader while the test reads the recorder through
 * this class, exactly like the other engine E2E probe sinks. The probe key is what binds one job to
 * one recorder, so a replacement job on the same cluster never mixes its events into the cancelled
 * job's record.
 */
public final class FinalCheckpointCancelProbe {

    private static final Map<String, Recorder> RECORDERS = new ConcurrentHashMap<>();

    private FinalCheckpointCancelProbe() {}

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
        private final AtomicLong writtenRows = new AtomicLong();
        private final List<Long> preparedRows = Collections.synchronizedList(new ArrayList<>());
        private final Map<Long, Long> snapshotRows = new ConcurrentHashMap<>();
        private final Set<Long> releasedSnapshotCheckpointIds =
                Collections.synchronizedSet(new HashSet<>());
        private final AtomicInteger abortPrepareCalls = new AtomicInteger();
        private final AtomicInteger closeCalls = new AtomicInteger();
        private final List<List<String>> commits = Collections.synchronizedList(new ArrayList<>());
        private final List<List<String>> aborts = Collections.synchronizedList(new ArrayList<>());

        /** Records a {@code createWriter} call, i.e. one deployment of the sink writer. */
        public void recordWriterCreation() {
            writerCreations.incrementAndGet();
        }

        public int writerCreations() {
            return writerCreations.get();
        }

        /** Records the writer's row counter after every consumed row. */
        public void recordWrittenRows(long rows) {
            writtenRows.set(rows);
        }

        public long writtenRows() {
            return writtenRows.get();
        }

        /** Records the row counter the writer staged when it prepared a commit for a barrier. */
        public void recordPrepare(long rows) {
            preparedRows.add(rows);
        }

        /** Row counters staged by {@code prepareCommit()}, in barrier order. */
        public List<Long> preparedRows() {
            synchronized (preparedRows) {
                return new ArrayList<>(preparedRows);
            }
        }

        /** Records the writer's row counter when it snapshots the given checkpoint. */
        public void recordSnapshot(long checkpointId, long rows) {
            snapshotRows.put(checkpointId, rows);
        }

        /** Snapshot requests the writer received, keyed by checkpoint id. */
        public Map<Long, Long> snapshotRows() {
            return new ConcurrentHashMap<>(snapshotRows);
        }

        /** Records that the writer returned from {@code snapshotState} of the given checkpoint. */
        public void recordSnapshotReleased(long checkpointId) {
            releasedSnapshotCheckpointIds.add(checkpointId);
        }

        /**
         * Checkpoints whose {@code snapshotState} the writer returned from, i.e. the hold ended.
         */
        public Set<Long> releasedSnapshotCheckpointIds() {
            synchronized (releasedSnapshotCheckpointIds) {
                return new HashSet<>(releasedSnapshotCheckpointIds);
            }
        }

        public void recordAbortPrepare() {
            abortPrepareCalls.incrementAndGet();
        }

        public int abortPrepareCalls() {
            return abortPrepareCalls.get();
        }

        /** Records the writer's terminal {@code close()} call. */
        public void recordClose() {
            closeCalls.incrementAndGet();
        }

        public int closeCalls() {
            return closeCalls.get();
        }

        /** Records every commit the committer was asked to perform. */
        public void recordCommit(List<String> aggregatedCommitInfo) {
            commits.add(copy(aggregatedCommitInfo));
        }

        /** Commit infos the committer was asked to commit, in call order. */
        public List<List<String>> commits() {
            synchronized (commits) {
                return new ArrayList<>(commits);
            }
        }

        /** Records every abort the committer was asked to perform. */
        public void recordAbort(List<String> aggregatedCommitInfo) {
            aborts.add(copy(aggregatedCommitInfo));
        }

        public List<List<String>> aborts() {
            synchronized (aborts) {
                return new ArrayList<>(aborts);
            }
        }

        private static List<String> copy(List<String> commitInfo) {
            return commitInfo == null ? Collections.emptyList() : new ArrayList<>(commitInfo);
        }
    }
}
