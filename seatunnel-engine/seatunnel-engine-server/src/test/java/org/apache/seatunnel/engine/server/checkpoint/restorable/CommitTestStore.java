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

package org.apache.seatunnel.engine.server.checkpoint.restorable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * JVM-wide record of the test sinks below; the job runs on the in-process Zeta node of the test.
 *
 * <p>The "external system" is {@link #committedTxns}: a transaction becomes visible the first time
 * it is committed, and committing it again is a no-op, like a transactional sink that accepts a
 * commit of an already committed transaction.
 */
public final class CommitTestStore {

    /** Fail the first commit after checkpoint completion that carries rows, once. */
    public static volatile boolean failFirstCommitWithRows;

    /**
     * Block the first commit after checkpoint completion that carries rows until {@link
     * #releaseBlockedCommit} opens; it then fails, like a commit on a worker that was lost.
     */
    public static volatile boolean blockFirstCommitWithRows;

    public static volatile CountDownLatch releaseBlockedCommit = new CountDownLatch(1);
    static final AtomicBoolean commitBlocked = new AtomicBoolean();

    /** Thread name of the blocked commit, "hz.&lt;instance name&gt;.&lt;pool&gt;". */
    public static volatile String blockedCommitThread;

    /** Fail the first writer restored from a checkpoint, once, so the pipeline restores again. */
    public static volatile boolean failFirstRestoredWriter;

    static final AtomicBoolean restoredWriterFailed = new AtomicBoolean();

    /** Rows the writers received. */
    public static final AtomicInteger writtenRows = new AtomicInteger();

    /** How often {@code restoreCommit} throws before it commits; -1 = always. */
    public static final AtomicInteger restoreCommitFailuresLeft = new AtomicInteger();

    static final AtomicBoolean commitFailed = new AtomicBoolean();
    public static volatile long failedCheckpointId = -1;
    public static final List<String> failedRows = Collections.synchronizedList(new ArrayList<>());

    /** "checkpointId/writerIndex" of every committed transaction, with its rows. */
    public static final Map<String, List<String>> committedTxns = new ConcurrentHashMap<>();

    /** Every row each time it became visible; a duplicate means a row was committed twice. */
    public static final List<String> committedRows =
            Collections.synchronizedList(new ArrayList<>());

    public static final AtomicInteger restoreCommitCalls = new AtomicInteger();
    public static final List<Long> restoreCommitCheckpointIds =
            Collections.synchronizedList(new ArrayList<>());
    public static final List<Long> restoredWriterCheckpointIds =
            Collections.synchronizedList(new ArrayList<>());

    public static void reset() {
        failFirstCommitWithRows = false;
        blockFirstCommitWithRows = false;
        releaseBlockedCommit.countDown();
        releaseBlockedCommit = new CountDownLatch(1);
        commitBlocked.set(false);
        blockedCommitThread = null;
        failFirstRestoredWriter = false;
        restoredWriterFailed.set(false);
        writtenRows.set(0);
        restoreCommitFailuresLeft.set(0);
        commitFailed.set(false);
        failedCheckpointId = -1;
        failedRows.clear();
        committedTxns.clear();
        committedRows.clear();
        restoreCommitCalls.set(0);
        restoreCommitCheckpointIds.clear();
        restoredWriterCheckpointIds.clear();
    }

    /** The commit after checkpoint completion, shared by both committers. */
    static void commit(List<CommitTestSink.CommitInfo> infos) throws IOException {
        for (CommitTestSink.CommitInfo info : infos) {
            if (failFirstCommitWithRows
                    && !info.rows.isEmpty()
                    && commitFailed.compareAndSet(false, true)) {
                failedCheckpointId = info.checkpointId;
                failedRows.addAll(info.rows);
                throw new IOException(
                        "injected commit failure for checkpoint " + info.checkpointId);
            }
            if (blockFirstCommitWithRows
                    && !info.rows.isEmpty()
                    && commitBlocked.compareAndSet(false, true)) {
                failedCheckpointId = info.checkpointId;
                failedRows.addAll(info.rows);
                blockedCommitThread = Thread.currentThread().getName();
                try {
                    releaseBlockedCommit.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new IOException(
                        "commit of checkpoint " + info.checkpointId + " lost with its worker");
            }
            apply(info);
        }
    }

    /** Makes the transaction visible unless it already is. */
    static void apply(CommitTestSink.CommitInfo info) {
        String key = info.checkpointId + "/" + info.writer;
        if (committedTxns.putIfAbsent(key, info.rows) == null) {
            committedRows.addAll(info.rows);
        }
    }

    /** The highest checkpoint id with a committed transaction, or -1. */
    public static long lastCommittedCheckpointId() {
        return committedTxns.keySet().stream()
                .mapToLong(key -> Long.parseLong(key.substring(0, key.indexOf('/'))))
                .max()
                .orElse(-1L);
    }

    /** The checkpoint the last restored writer was restored from, or -1. */
    public static long lastRestoredCheckpointId() {
        synchronized (restoredWriterCheckpointIds) {
            return restoredWriterCheckpointIds.isEmpty()
                    ? -1L
                    : restoredWriterCheckpointIds.get(restoredWriterCheckpointIds.size() - 1);
        }
    }

    private CommitTestStore() {}
}
