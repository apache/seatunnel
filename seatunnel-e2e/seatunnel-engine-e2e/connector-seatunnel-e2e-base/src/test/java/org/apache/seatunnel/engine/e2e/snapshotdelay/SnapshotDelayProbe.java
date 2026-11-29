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
 */
public final class SnapshotDelayProbe {

    private static final Map<String, NavigableSet<Long>> CHECKPOINT_IDS = new ConcurrentHashMap<>();

    private SnapshotDelayProbe() {}

    /** Forgets every id recorded by a previous test case. */
    public static void reset() {
        CHECKPOINT_IDS.clear();
    }

    /**
     * Records that the writer bound to {@code key} received the barrier of {@code checkpointId}.
     */
    public static void record(String key, long checkpointId) {
        CHECKPOINT_IDS
                .computeIfAbsent(key, ignored -> new ConcurrentSkipListSet<>())
                .add(checkpointId);
    }

    /** Snapshot of the ids recorded for {@code key}, in ascending order. */
    public static NavigableSet<Long> ids(String key) {
        NavigableSet<Long> ids = CHECKPOINT_IDS.get(key);
        return ids == null ? Collections.emptyNavigableSet() : new ConcurrentSkipListSet<>(ids);
    }

    /** Smallest recorded id strictly greater than {@code checkpointId}, or {@code null}. */
    public static Long firstAfter(String key, long checkpointId) {
        NavigableSet<Long> ids = CHECKPOINT_IDS.get(key);
        return ids == null ? null : ids.higher(checkpointId);
    }
}
