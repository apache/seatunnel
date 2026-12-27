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

package org.apache.seatunnel.engine.e2e.restorefailure;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-JVM observation point shared by {@code FailedRestoreWriterIT} and its test-only sink.
 *
 * <p>The sink runs inside the engine's task thread and cannot carry state across the savepoint, so
 * every event the test needs is reported here: writer creations, restore attempts, the rows that
 * reached the writer, and whether the next restore must be rejected. The recorder is keyed by a
 * per-test probe key so several runs in one JVM stay isolated.
 */
public final class RestoreFailureProbe {

    /**
     * Failure text the fixture throws from {@code restoreWriter}; the job result must surface it.
     */
    public static final String RESTORE_FAILURE_MESSAGE =
            "Injected failure while restoring the sink writer state";

    private static final Map<String, Recorder> RECORDERS = new ConcurrentHashMap<>();

    private RestoreFailureProbe() {}

    public static Recorder recorder(String probeKey) {
        return RECORDERS.computeIfAbsent(probeKey, key -> new Recorder());
    }

    public static void reset(String probeKey) {
        RECORDERS.put(probeKey, new Recorder());
    }

    /** Thread-safe counters and the injection switch for one probe key. */
    public static final class Recorder {

        private final AtomicInteger writerCreations = new AtomicInteger();
        private final AtomicInteger restoreAttempts = new AtomicInteger();
        private final AtomicLong rowsWritten = new AtomicLong();
        private final AtomicBoolean restoreFailureArmed = new AtomicBoolean();

        public void armRestoreFailure() {
            restoreFailureArmed.set(true);
        }

        public boolean isRestoreFailureArmed() {
            return restoreFailureArmed.get();
        }

        public void recordWriterCreation() {
            writerCreations.incrementAndGet();
        }

        public int writerCreations() {
            return writerCreations.get();
        }

        public int recordRestoreAttempt() {
            return restoreAttempts.incrementAndGet();
        }

        public int restoreAttempts() {
            return restoreAttempts.get();
        }

        public void recordRow() {
            rowsWritten.incrementAndGet();
        }

        public long rowsWritten() {
            return rowsWritten.get();
        }
    }
}
