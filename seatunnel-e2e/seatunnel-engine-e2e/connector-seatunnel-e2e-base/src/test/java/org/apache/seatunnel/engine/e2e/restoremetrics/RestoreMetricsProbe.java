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

package org.apache.seatunnel.engine.e2e.restoremetrics;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Test-side bookkeeping of the {@link RestoreMetricsProbeSink} writers of one job.
 *
 * <p>The probe is written for the case where a pipeline is restored after a task failure: the first
 * writer fails on purpose after a fixed number of rows, every later writer of the same sink label
 * runs normally. The test reads these counters to know <em>when</em> the first attempt failed and
 * <em>when</em> the restored attempt was deployed, without having to parse engine logs.
 */
public final class RestoreMetricsProbe {

    private static final Map<String, SinkState> STATES = new ConcurrentHashMap<>();

    private RestoreMetricsProbe() {}

    public static SinkState of(String label) {
        return STATES.computeIfAbsent(label, key -> new SinkState());
    }

    /** Clears all counters; called before each test so runs cannot influence each other. */
    public static void reset() {
        STATES.clear();
    }

    /** Counters of all writers that used one sink label. */
    public static final class SinkState {

        private final AtomicInteger writerOpenCount = new AtomicInteger();
        private final AtomicInteger failedAttemptCount = new AtomicInteger();
        private final AtomicBoolean failureAlreadyFired = new AtomicBoolean();

        void writerOpened() {
            writerOpenCount.incrementAndGet();
        }

        /**
         * Marks the one intentional failure of this label.
         *
         * @return true only for the first caller, so the restored attempt is never failed again
         */
        boolean fireFailureOnce() {
            if (failureAlreadyFired.compareAndSet(false, true)) {
                failedAttemptCount.incrementAndGet();
                return true;
            }
            return false;
        }

        /** Number of writer instances opened so far; 2 means the pipeline was restored. */
        public int writerOpenCount() {
            return writerOpenCount.get();
        }

        /** Number of intentional failures fired so far. */
        public int failedAttemptCount() {
            return failedAttemptCount.get();
        }
    }
}
