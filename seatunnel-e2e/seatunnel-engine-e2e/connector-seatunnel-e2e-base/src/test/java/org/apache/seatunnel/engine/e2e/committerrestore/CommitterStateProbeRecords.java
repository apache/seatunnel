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

package org.apache.seatunnel.engine.e2e.committerrestore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Static observation surface shared by the test-only probe sink and {@link
 * CommitterStateRestoreIT}.
 *
 * <p>The Zeta cluster of the engine E2E tests runs inside the test JVM, so the sink implementation
 * can publish exactly what the engine did to the restored writer and the restored aggregated
 * committer instead of inferring it from timings: which checkpoint each of them was restored from,
 * which checkpoints the committer committed, when the injected failure fired, and how many rows the
 * writers accepted.
 *
 * <p>All records are append-only and copied on read so the test thread never observes a partially
 * mutated list while a task thread appends to it.
 */
public final class CommitterStateProbeRecords {

    private static final List<CommitRecord> COMMITS =
            Collections.synchronizedList(new ArrayList<>());

    private static final List<WriterRestoreRecord> WRITER_RESTORES =
            Collections.synchronizedList(new ArrayList<>());

    private static final List<CommitterRestoreRecord> COMMITTER_RESTORES =
            Collections.synchronizedList(new ArrayList<>());

    private static final AtomicLong WRITTEN_ROWS = new AtomicLong();

    private static final AtomicLong FAILURE_TIMESTAMP_NANOS = new AtomicLong(-1L);

    private static volatile boolean armed;

    private CommitterStateProbeRecords() {}

    public static synchronized void reset() {
        COMMITS.clear();
        WRITER_RESTORES.clear();
        COMMITTER_RESTORES.clear();
        WRITTEN_ROWS.set(0L);
        FAILURE_TIMESTAMP_NANOS.set(-1L);
        armed = false;
    }

    /** Arms the probe writer: the next {@code write()} call fails the current attempt once. */
    public static void arm() {
        armed = true;
    }

    public static boolean isArmed() {
        return armed;
    }

    /**
     * Records the one injected failure.
     *
     * @return {@code true} exactly once, for the write call that must fail the attempt
     */
    public static boolean recordFailure() {
        return FAILURE_TIMESTAMP_NANOS.compareAndSet(-1L, System.nanoTime());
    }

    public static boolean hasFailed() {
        return FAILURE_TIMESTAMP_NANOS.get() != -1L;
    }

    public static long failureTimestampNanos() {
        return FAILURE_TIMESTAMP_NANOS.get();
    }

    public static void recordWrittenRow() {
        WRITTEN_ROWS.incrementAndGet();
    }

    public static long writtenRows() {
        return WRITTEN_ROWS.get();
    }

    public static void recordCommit(long checkpointId, long rows) {
        COMMITS.add(new CommitRecord(checkpointId, rows, System.nanoTime()));
    }

    public static List<CommitRecord> commits() {
        synchronized (COMMITS) {
            return new ArrayList<>(COMMITS);
        }
    }

    /** Checkpoint ids the aggregated committer has committed, in commit order. */
    public static List<Long> committedCheckpointIds() {
        List<Long> ids = new ArrayList<>();
        for (CommitRecord record : commits()) {
            ids.add(record.getCheckpointId());
        }
        return ids;
    }

    public static Long lastCommittedCheckpointId() {
        List<CommitRecord> records = commits();
        return records.isEmpty() ? null : records.get(records.size() - 1).getCheckpointId();
    }

    public static void recordWriterRestore(long checkpointId, long restoredRows) {
        WRITER_RESTORES.add(new WriterRestoreRecord(checkpointId, restoredRows));
    }

    public static List<WriterRestoreRecord> writerRestores() {
        synchronized (WRITER_RESTORES) {
            return new ArrayList<>(WRITER_RESTORES);
        }
    }

    /**
     * Records one {@code SinkAggregatedCommitter#restoreCommit} invocation.
     *
     * @param checkpointIds the checkpoint ids carried by the restored aggregated commit info; empty
     *     when the engine restored the committer without any state
     */
    public static void recordCommitterRestore(List<Long> checkpointIds) {
        COMMITTER_RESTORES.add(new CommitterRestoreRecord(checkpointIds, System.nanoTime()));
    }

    public static List<CommitterRestoreRecord> committerRestores() {
        synchronized (COMMITTER_RESTORES) {
            return new ArrayList<>(COMMITTER_RESTORES);
        }
    }

    /** One {@code SinkAggregatedCommitter#commit} call, timestamped for cross-checking ordering. */
    public static final class CommitRecord {
        private final long checkpointId;
        private final long rows;
        private final long timestampNanos;

        CommitRecord(long checkpointId, long rows, long timestampNanos) {
            this.checkpointId = checkpointId;
            this.rows = rows;
            this.timestampNanos = timestampNanos;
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
            return "checkpointId="
                    + checkpointId
                    + ", rows="
                    + rows
                    + ", timestampNanos="
                    + timestampNanos;
        }
    }

    /**
     * One {@code SinkAggregatedCommitter#restoreCommit} call, timestamped so the test can tell the
     * stateless restore handshake of the initial deployment from the one issued by the actual
     * in-place restore after the injected failure.
     */
    public static final class CommitterRestoreRecord {
        private final List<Long> checkpointIds;
        private final long timestampNanos;

        CommitterRestoreRecord(List<Long> checkpointIds, long timestampNanos) {
            this.checkpointIds = new ArrayList<>(checkpointIds);
            this.timestampNanos = timestampNanos;
        }

        public List<Long> getCheckpointIds() {
            return new ArrayList<>(checkpointIds);
        }

        public long getTimestampNanos() {
            return timestampNanos;
        }

        @Override
        public String toString() {
            return "checkpointIds=" + checkpointIds + ", timestampNanos=" + timestampNanos;
        }
    }

    /** One {@code SeaTunnelSink#restoreWriter} call and the checkpoint state it received. */
    public static final class WriterRestoreRecord {
        private final long checkpointId;
        private final long restoredRows;

        WriterRestoreRecord(long checkpointId, long restoredRows) {
            this.checkpointId = checkpointId;
            this.restoredRows = restoredRows;
        }

        public long getCheckpointId() {
            return checkpointId;
        }

        public long getRestoredRows() {
            return restoredRows;
        }

        @Override
        public String toString() {
            return "checkpointId=" + checkpointId + ", restoredRows=" + restoredRows;
        }
    }
}
