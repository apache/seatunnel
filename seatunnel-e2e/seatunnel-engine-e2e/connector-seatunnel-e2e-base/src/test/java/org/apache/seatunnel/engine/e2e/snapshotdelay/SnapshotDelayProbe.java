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

package org.apache.seatunnel.engine.e2e.snapshotdelay;

import java.util.Collections;
import java.util.Map;
import java.util.NavigableSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;

/**
 * Test-only registry of the checkpoint ids that reached the sink writer's {@code snapshotState}.
 *
 * <p>The Zeta cluster used by the engine E2E tests runs entirely inside the test JVM, so a static
 * registry keyed by a per-pipeline record key is enough to observe every checkpoint barrier that
 * the master actually delivered to each pipeline. The engine's client checkpoint-history protocol
 * cannot be used for this: on current {@code dev} it fails inside the master with {@code
 * AssertionError: Waiting for response on this thread is illegal} (issue #13504), which is
 * unrelated to the restore contract under test.
 *
 * <p>Besides the ordered id history, the registry keeps the <b>first</b> id recorded after {@link
 * #beginGeneration()}. A restore check must look at that first event instead of filtering the
 * history by a saved id: a filtered lookup drops every id at or below the threshold, so a counter
 * restored too low - or restored from the job-wide minimum - would look correct as soon as the
 * pipeline caught up past the threshold.
 */
public final class SnapshotDelayProbe {

    private static final Map<String, NavigableSet<Long>> CHECKPOINT_IDS = new ConcurrentHashMap<>();

    /** First id recorded for each key since the last {@link #beginGeneration()}. */
    private static final Map<String, Long> FIRST_ID_IN_GENERATION = new ConcurrentHashMap<>();

    private SnapshotDelayProbe() {}

    /** Forgets every id recorded by a previous test case. */
    public static void reset() {
        CHECKPOINT_IDS.clear();
        FIRST_ID_IN_GENERATION.clear();
    }

    /**
     * Forgets the recorded first ids and starts a new observation generation.
     *
     * <p>Call it after the previous generation's sinks stopped and before the next generation is
     * submitted: the first barrier recorded afterwards is that generation's first barrier, which is
     * exactly what a restored per-pipeline counter has to be checked against. The ordered history
     * of {@link #ids(String)} is kept across generations for diagnostics and for the
     * savepoint-containment checks.
     */
    public static void beginGeneration() {
        FIRST_ID_IN_GENERATION.clear();
    }

    /**
     * Records that the writer bound to {@code key} received the barrier of {@code checkpointId}.
     */
    public static void record(String key, long checkpointId) {
        CHECKPOINT_IDS
                .computeIfAbsent(key, ignored -> new ConcurrentSkipListSet<>())
                .add(checkpointId);
        FIRST_ID_IN_GENERATION.putIfAbsent(key, checkpointId);
    }

    /** Snapshot of the ids recorded for {@code key}, in ascending order. */
    public static NavigableSet<Long> ids(String key) {
        NavigableSet<Long> ids = CHECKPOINT_IDS.get(key);
        return ids == null ? Collections.emptyNavigableSet() : new ConcurrentSkipListSet<>(ids);
    }

    /**
     * First id recorded for {@code key} since the current generation began, or {@code null} when
     * that pipeline has not received a barrier in this generation yet.
     */
    public static Long firstInGeneration(String key) {
        return FIRST_ID_IN_GENERATION.get(key);
    }
}
