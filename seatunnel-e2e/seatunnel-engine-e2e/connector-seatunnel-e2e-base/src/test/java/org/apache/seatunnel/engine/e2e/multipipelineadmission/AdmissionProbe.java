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

package org.apache.seatunnel.engine.e2e.multipipelineadmission;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Process-wide observations of the test-only sink used by the multi-pipeline admission E2E.
 *
 * <p>The Zeta worker executes the test pipeline in this JVM, so the test can observe whether a
 * pipeline ever opened a writer or wrote a row without instrumenting the engine. Every observation
 * is keyed by the sink's {@code label} option, which is how the two pipelines of the target job are
 * told apart.
 */
public final class AdmissionProbe {

    private static final ConcurrentMap<String, Counters> COUNTERS = new ConcurrentHashMap<>();

    private AdmissionProbe() {}

    /** Clears every observation. Called before a scenario so previous tests cannot leak in. */
    public static void reset() {
        COUNTERS.clear();
    }

    public static void onWriterOpened(String label) {
        counters(label).writersOpened.incrementAndGet();
    }

    public static void onRowWritten(String label) {
        counters(label).rowsWritten.incrementAndGet();
    }

    public static long writersOpened(String label) {
        return counters(label).writersOpened.get();
    }

    public static long rowsWritten(String label) {
        return counters(label).rowsWritten.get();
    }

    private static Counters counters(String label) {
        return COUNTERS.computeIfAbsent(label, ignored -> new Counters());
    }

    private static final class Counters {
        private final AtomicLong writersOpened = new AtomicLong();
        private final AtomicLong rowsWritten = new AtomicLong();
    }
}
