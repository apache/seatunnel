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

package org.apache.seatunnel.engine.e2e.jobfailing;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Test-only control point that decides when the {@link FailOnDemandSink} writer of one pipeline
 * fails.
 *
 * <p>The whole Zeta cluster of the engine E2E tests runs inside the test JVM, so a static registry
 * keyed by a per-test key is enough to let the test thread pick the exact write that must fail. The
 * sink config and the test share only that key.
 *
 * <p>Failing on demand matters here: the test has to make one pipeline fail only after both
 * pipelines of the job are RUNNING and have consumed rows, otherwise the failure could race the
 * deployment and the window "the failed job is already terminal while its cancelled sibling is
 * still stuck inside close()" would never open in a repeatable way.
 */
public final class FailOnDemandGate {

    /** Whether the writer bound to a key must fail on its next write. */
    private static final Map<String, AtomicBoolean> FAIL_NOW = new ConcurrentHashMap<>();

    /** Number of writer instances created per key. */
    private static final Map<String, AtomicInteger> WRITERS = new ConcurrentHashMap<>();

    /** Number of rows written (but not rejected) per key. */
    private static final Map<String, AtomicInteger> ROWS = new ConcurrentHashMap<>();

    /** Number of writers that completed {@code close()} per key. */
    private static final Map<String, AtomicInteger> CLOSED = new ConcurrentHashMap<>();

    private FailOnDemandGate() {}

    /**
     * Arms the gate: every writer bound to {@code key} throws on its next call to {@code write()}.
     *
     * @param key the key passed to the sink configuration
     */
    public static void armFailure(String key) {
        FAIL_NOW.computeIfAbsent(key, ignored -> new AtomicBoolean()).set(true);
    }

    /**
     * Tells whether the writer bound to {@code key} must fail now.
     *
     * @param key the key passed to the sink configuration
     * @return {@code true} once {@link #armFailure(String)} was called for the key
     */
    public static boolean shouldFail(String key) {
        AtomicBoolean failNow = FAIL_NOW.get(key);
        return failNow != null && failNow.get();
    }

    /**
     * Registers a new writer instance for the key.
     *
     * @param key the key passed to the sink configuration
     */
    public static void writerCreated(String key) {
        WRITERS.computeIfAbsent(key, ignored -> new AtomicInteger()).incrementAndGet();
    }

    /**
     * Registers one row written for the key.
     *
     * @param key the key passed to the sink configuration
     */
    public static void rowWritten(String key) {
        ROWS.computeIfAbsent(key, ignored -> new AtomicInteger()).incrementAndGet();
    }

    /**
     * Registers that a writer for the key completed {@code close()}.
     *
     * @param key the key passed to the sink configuration
     */
    public static void writerClosed(String key) {
        CLOSED.computeIfAbsent(key, ignored -> new AtomicInteger()).incrementAndGet();
    }

    public static int writerCount(String key) {
        AtomicInteger writers = WRITERS.get(key);
        return writers == null ? 0 : writers.get();
    }

    public static int writtenRows(String key) {
        AtomicInteger rows = ROWS.get(key);
        return rows == null ? 0 : rows.get();
    }

    public static int closedWriters(String key) {
        AtomicInteger closed = CLOSED.get(key);
        return closed == null ? 0 : closed.get();
    }

    /**
     * Forgets everything recorded for the key. Called from the test's finally block so a leaked
     * writer can never influence another test.
     *
     * @param key the key passed to the sink configuration
     */
    public static void clear(String key) {
        FAIL_NOW.remove(key);
        WRITERS.remove(key);
        ROWS.remove(key);
        CLOSED.remove(key);
    }
}
