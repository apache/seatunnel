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

package org.apache.seatunnel.engine.e2e.checkpointpacing;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Test-only recorder of the checkpoint barriers that reach a sink writer, keyed by a per-test probe
 * key.
 *
 * <p>The Zeta cluster used by the engine E2E tests runs inside the test JVM, so a static registry
 * is enough to observe, from the test thread, when the task of the sink received a barrier. The
 * timestamp is taken inside {@code snapshotState}, i.e. when the barrier actually reached the task,
 * which is later than the moment the coordinator admitted the checkpoint and earlier than its
 * completion, so it is an arrival observation rather than a pacing boundary: the pacing oracle
 * compares the trigger and completed timestamps the engine itself records on its {@code
 * CompletedCheckpoint}. Arrivals are used here to prove the job keeps checkpointing, that the
 * observed ids are consecutive, and which checkpoints must be completed before the job is stopped.
 */
public final class CheckpointBarrierRecorder {

    /** Barrier observations per probe key: each entry is {@code [checkpointId, epochMillis]}. */
    private static final Map<String, List<long[]>> RECORDS = new ConcurrentHashMap<>();

    private CheckpointBarrierRecorder() {}

    /** Forgets every recorded barrier of the key. */
    public static void reset(String probeKey) {
        RECORDS.remove(probeKey);
    }

    /** Forgets every recorded barrier of the key after a test run. */
    public static void clear(String probeKey) {
        RECORDS.remove(probeKey);
    }

    /**
     * Records one barrier arrival. Called from the task thread that owns the writer.
     *
     * @param probeKey key configured on the sink
     * @param checkpointId id carried by the barrier
     */
    static void record(String probeKey, long checkpointId) {
        List<long[]> records = RECORDS.computeIfAbsent(probeKey, key -> new ArrayList<>());
        synchronized (records) {
            records.add(new long[] {checkpointId, System.currentTimeMillis()});
        }
    }

    /**
     * Returns a snapshot of the observed barriers, ordered by arrival.
     *
     * @param probeKey key configured on the sink
     * @return list of {@code [checkpointId, epochMillis]} entries
     */
    public static List<long[]> records(String probeKey) {
        List<long[]> records = RECORDS.get(probeKey);
        if (records == null) {
            return new ArrayList<>();
        }
        synchronized (records) {
            return new ArrayList<>(records);
        }
    }

    /** Returns how many barriers reached the sink for the key. */
    public static int size(String probeKey) {
        // Read the size through the same lock as the append: ConcurrentHashMap safely publishes the
        // list reference, not the later mutations of the list itself.
        return records(probeKey).size();
    }
}
