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

package org.apache.seatunnel.engine.e2e.abortprepare;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-JVM observation point shared by the test and the test-only sink of {@code
 * SinkAbortPrepareOnCheckpointFailureIT}.
 *
 * <p>The sink writer runs inside the engine's task thread, so it reports the checkpoint protocol
 * events the test needs into this static registry: every {@code prepareCommit} attempt, every
 * {@code abortPrepare}, whether a staged (prepared but never committed) payload was outstanding
 * when the abort arrived, and whether a later {@code prepareCommit} would have seen a stale
 * payload. A per-run probe key keeps the recorder isolated between test runs in one JVM.
 */
public final class AbortPrepareProbe {

    private static final Map<String, Recorder> RECORDERS = new ConcurrentHashMap<>();

    private AbortPrepareProbe() {}

    public static Recorder recorder(String probeKey) {
        return RECORDERS.computeIfAbsent(probeKey, key -> new Recorder());
    }

    public static void remove(String probeKey) {
        RECORDERS.remove(probeKey);
    }

    /** One {@code abortPrepare} call as the writer observed it. */
    public static final class AbortEvent {
        private final long checkpointId;
        private final boolean stagedPayloadPresent;

        AbortEvent(long checkpointId, boolean stagedPayloadPresent) {
            this.checkpointId = checkpointId;
            this.stagedPayloadPresent = stagedPayloadPresent;
        }

        public long getCheckpointId() {
            return checkpointId;
        }

        public boolean isStagedPayloadPresent() {
            return stagedPayloadPresent;
        }

        @Override
        public String toString() {
            return "AbortEvent{checkpointId="
                    + checkpointId
                    + ", stagedPayloadPresent="
                    + stagedPayloadPresent
                    + '}';
        }
    }

    /** Thread-safe event recorder for one probe key. */
    public static final class Recorder {

        private final AtomicBoolean armed = new AtomicBoolean(false);
        private final AtomicBoolean failureInjected = new AtomicBoolean(false);
        private final AtomicBoolean stagedPayload = new AtomicBoolean(false);
        private final AtomicLong failedCheckpointId = new AtomicLong(-1L);
        private final AtomicLong pendingCheckpointId = new AtomicLong(-1L);
        private final AtomicInteger prepareCommitCalls = new AtomicInteger();
        private final AtomicInteger restores = new AtomicInteger();
        private final AtomicLong restoredRows = new AtomicLong(-1L);
        private final AtomicInteger staleStagingViolations = new AtomicInteger();
        private final List<Long> preparedCheckpointIds =
                Collections.synchronizedList(new ArrayList<>());
        private final List<AbortEvent> aborts = Collections.synchronizedList(new ArrayList<>());

        /** Checkpoint id to the row counter the writer snapshotted for that checkpoint. */
        private final Map<Long, Long> snapshotRows = new ConcurrentSkipListMap<>();

        /** Arms the writer to fail the next {@code prepareCommit} after staging a payload. */
        public void arm() {
            armed.set(true);
        }

        /** Returns true exactly once, for the checkpoint that must fail its preparation. */
        boolean markFailureInjected() {
            return armed.get() && failureInjected.compareAndSet(false, true);
        }

        void recordPrepareStart(long checkpointId) {
            prepareCommitCalls.incrementAndGet();
            preparedCheckpointIds.add(checkpointId);
            pendingCheckpointId.set(checkpointId);
            if (stagedPayload.get()) {
                // A previous preparation staged a payload that was never rolled back. The engine
                // owes the writer an abortPrepare call for that preparation; if it skipped it, this
                // counter proves that a later checkpoint would have committed a stale payload.
                staleStagingViolations.incrementAndGet();
            }
        }

        void recordStagedPayload(long checkpointId) {
            stagedPayload.set(true);
            failedCheckpointId.set(checkpointId);
        }

        void recordSnapshot(long checkpointId, long rows) {
            snapshotRows.put(checkpointId, rows);
        }

        void recordAbort() {
            AbortEvent event =
                    new AbortEvent(pendingCheckpointId.get(), stagedPayload.getAndSet(false));
            aborts.add(event);
        }

        void recordRestore(long rows) {
            restores.incrementAndGet();
            restoredRows.set(rows);
        }

        public int prepareCommitCalls() {
            return prepareCommitCalls.get();
        }

        public List<Long> preparedCheckpointIds() {
            synchronized (preparedCheckpointIds) {
                return new ArrayList<>(preparedCheckpointIds);
            }
        }

        public List<AbortEvent> aborts() {
            synchronized (aborts) {
                return new ArrayList<>(aborts);
            }
        }

        public long failedCheckpointId() {
            return failedCheckpointId.get();
        }

        public Map<Long, Long> snapshotRows() {
            return new ConcurrentSkipListMap<>(snapshotRows);
        }

        public int restores() {
            return restores.get();
        }

        public long restoredRows() {
            return restoredRows.get();
        }

        public int staleStagingViolations() {
            return staleStagingViolations.get();
        }
    }
}
