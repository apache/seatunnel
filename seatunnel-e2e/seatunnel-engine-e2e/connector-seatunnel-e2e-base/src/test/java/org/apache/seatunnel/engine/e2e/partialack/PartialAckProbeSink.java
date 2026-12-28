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

package org.apache.seatunnel.engine.e2e.partialack;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Test-only sink with writer parallelism two whose designated writer parks inside its first {@link
 * SinkWriter#snapshotState(long)} call until the test releases it.
 *
 * <p>The Zeta cluster of the engine E2E tests runs inside the test JVM, so the static bookkeeping
 * in this class lets the test observe, without any timing guesswork:
 *
 * <ul>
 *   <li>which checkpoint ids each parallel writer was asked to snapshot, in call order;
 *   <li>the exact writer state each writer returned for each checkpoint id, so the persisted
 *       checkpoint payload can be compared against what the writers actually produced;
 *   <li>the moment the designated writer is parked, so the test can observe the coordinator while
 *       one of the pipeline's task groups is provably still missing its acknowledgement.
 * </ul>
 *
 * <p>This is a fixture only: it does not emulate any connector behaviour, it just makes the
 * per-subtask checkpoint acknowledgement observable and holdable.
 */
public class PartialAckProbeSink
        implements SeaTunnelSink<SeaTunnelRow, PartialAckWriterState, Void, Void> {

    /** Writer parallelism configured for the job; must match the conf's {@code parallelism}. */
    public static final int PARALLELISM = 2;

    /** The writer that parks inside its first snapshot; the other writer acknowledges normally. */
    public static final int PARK_SUBTASK_INDEX = 1;

    /** Upper bound for the hold so a broken test cannot keep the JVM's task thread forever. */
    private static final long HOLD_TIMEOUT_MINUTES = 2L;

    /** Checkpoint ids each writer was asked to snapshot, in call order. */
    private static final Map<Integer, List<Long>> SNAPSHOT_IDS = new ConcurrentHashMap<>();

    /** The writer state each writer returned for a checkpoint id, keyed by {@code idx:cpId}. */
    private static final Map<String, PartialAckWriterState> SNAPSHOT_STATES =
            new ConcurrentHashMap<>();

    /** Rows consumed per writer. */
    private static final Map<Integer, AtomicLong> ROWS = new ConcurrentHashMap<>();

    private static volatile CountDownLatch parked = new CountDownLatch(1);

    private static volatile CountDownLatch release = new CountDownLatch(1);

    private static final AtomicBoolean PARK_ARMED = new AtomicBoolean(true);

    /** Resets the fixture before a test submits a job. */
    public static void reset() {
        SNAPSHOT_IDS.clear();
        SNAPSHOT_STATES.clear();
        ROWS.clear();
        PARK_ARMED.set(true);
        parked = new CountDownLatch(1);
        release = new CountDownLatch(1);
    }

    /** Waits until the designated writer is parked inside its first snapshot. */
    public static boolean awaitParked(long timeout, TimeUnit unit) throws InterruptedException {
        return parked.await(timeout, unit);
    }

    /** Releases the parked snapshot so the pending checkpoint can complete. */
    public static void release() {
        release.countDown();
    }

    /** Returns the checkpoint ids the given writer was asked to snapshot, in call order. */
    public static List<Long> snapshotIdsOf(int subtaskIndex) {
        return new CopyOnWriteArrayList<>(
                SNAPSHOT_IDS.getOrDefault(subtaskIndex, Collections.emptyList()));
    }

    /** Returns the writer state the given writer returned for the given checkpoint id. */
    public static PartialAckWriterState snapshotStateOf(int subtaskIndex, long checkpointId) {
        return SNAPSHOT_STATES.get(stateKey(subtaskIndex, checkpointId));
    }

    /** Returns the live row counter of the given writer. */
    public static long rowsOf(int subtaskIndex) {
        AtomicLong rows = ROWS.get(subtaskIndex);
        return rows == null ? 0L : rows.get();
    }

    private static String stateKey(int subtaskIndex, long checkpointId) {
        return subtaskIndex + ":" + checkpointId;
    }

    @Override
    public String getPluginName() {
        return PartialAckProbeSinkFactory.IDENTIFIER;
    }

    @Override
    public Optional<Serializer<PartialAckWriterState>> getWriterStateSerializer() {
        return Optional.of(new PartialAckWriterStateSerializer());
    }

    @Override
    public SinkWriter<SeaTunnelRow, Void, PartialAckWriterState> createWriter(
            SinkWriter.Context context) {
        return new ProbeWriter(context.getIndexOfSubtask());
    }

    private static final class ProbeWriter
            implements SinkWriter<SeaTunnelRow, Void, PartialAckWriterState> {

        private final int subtaskIndex;
        private final AtomicLong rows;

        private ProbeWriter(int subtaskIndex) {
            this.subtaskIndex = subtaskIndex;
            this.rows = ROWS.computeIfAbsent(subtaskIndex, index -> new AtomicLong());
        }

        @Override
        public void write(SeaTunnelRow element) {
            rows.incrementAndGet();
        }

        @Override
        public List<PartialAckWriterState> snapshotState(long checkpointId) throws IOException {
            SNAPSHOT_IDS
                    .computeIfAbsent(subtaskIndex, index -> new CopyOnWriteArrayList<>())
                    .add(checkpointId);
            PartialAckWriterState state =
                    new PartialAckWriterState(subtaskIndex, rows.get(), checkpointId);
            SNAPSHOT_STATES.put(stateKey(subtaskIndex, checkpointId), state);
            if (subtaskIndex == PARK_SUBTASK_INDEX && PARK_ARMED.compareAndSet(true, false)) {
                parked.countDown();
                try {
                    if (!release.await(HOLD_TIMEOUT_MINUTES, TimeUnit.MINUTES)) {
                        throw new IOException(
                                "Timed out waiting for the test to release checkpoint "
                                        + checkpointId);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(
                            "Interrupted while holding checkpoint " + checkpointId, e);
                }
            }
            return Collections.singletonList(state);
        }

        @Override
        public Optional<Void> prepareCommit() {
            return Optional.empty();
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() {}
    }
}
