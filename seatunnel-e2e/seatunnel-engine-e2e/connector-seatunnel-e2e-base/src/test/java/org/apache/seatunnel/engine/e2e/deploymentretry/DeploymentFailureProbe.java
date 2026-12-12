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

package org.apache.seatunnel.engine.e2e.deploymentretry;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Test-only control point shared by the test thread and the task threads of the in-JVM Zeta
 * cluster.
 *
 * <p>The whole cluster runs inside the test JVM, so a static probe is enough to coordinate the two
 * sides. The test arms how many sink writer creations must fail; every {@code createWriter()} call
 * of {@link DeploymentFailureSink} reports itself here first, fails while the armed budget lasts
 * and otherwise opens a normal writer. The test can then observe exactly how many deployment
 * attempts the engine made, which is the only reliable way to assert that pipeline restores
 * consumed {@code job.retry.times} instead of looping or stopping early.
 *
 * <p>The probe deliberately keeps no reference to engine classes: it is a passive recorder, so a
 * failing assertion always describes the engine's scheduling behaviour rather than the fixture.
 */
public final class DeploymentFailureProbe {

    /** Incremented once per {@code createWriter()} call, including the failed ones. */
    private static final AtomicInteger CREATE_WRITER_ATTEMPTS = new AtomicInteger();

    /** Number of leading attempts that must throw; the rest create a real writer. */
    private static final AtomicInteger FAILURES_TO_INJECT = new AtomicInteger();

    /** Rows accepted by every writer that was actually created. */
    private static final AtomicLong ROWS_WRITTEN = new AtomicLong();

    /** Writers currently open; a restored pipeline must end with exactly one. */
    private static final AtomicInteger LIVE_WRITERS = new AtomicInteger();

    /** Rows buffered by the writer whose creation is in progress, used only for diagnostics. */
    private static final List<String> FAILURE_MESSAGES =
            Collections.synchronizedList(new ArrayList<>());

    /** Monotonic sequence of writer generations that were opened, newest last. */
    private static final List<Long> OPENED_GENERATIONS = new CopyOnWriteArrayList<>();

    private static final AtomicLong GENERATION = new AtomicLong();

    private DeploymentFailureProbe() {}

    /**
     * Resets every counter and arms the failure budget.
     *
     * @param failuresToInject number of leading {@code createWriter()} calls that must throw
     */
    public static void arm(int failuresToInject) {
        CREATE_WRITER_ATTEMPTS.set(0);
        FAILURES_TO_INJECT.set(failuresToInject);
        ROWS_WRITTEN.set(0);
        LIVE_WRITERS.set(0);
        GENERATION.set(0);
        FAILURE_MESSAGES.clear();
        OPENED_GENERATIONS.clear();
    }

    /**
     * Called by {@link DeploymentFailureSink#createWriter} before the writer is built.
     *
     * @throws IllegalStateException while the armed failure budget lasts
     */
    public static void beforeCreateWriter() {
        int attempt = CREATE_WRITER_ATTEMPTS.incrementAndGet();
        if (attempt <= FAILURES_TO_INJECT.get()) {
            String message =
                    "injected sink writer creation failure, attempt "
                            + attempt
                            + " of "
                            + FAILURES_TO_INJECT.get();
            FAILURE_MESSAGES.add(message);
            throw new IllegalStateException(message);
        }
    }

    /** Records that a writer was created successfully. */
    public static void writerOpened() {
        LIVE_WRITERS.incrementAndGet();
        OPENED_GENERATIONS.add(GENERATION.incrementAndGet());
    }

    /** Records that a created writer was closed. */
    public static void writerClosed() {
        LIVE_WRITERS.decrementAndGet();
    }

    /** Records one row accepted by a created writer. */
    public static void rowWritten() {
        ROWS_WRITTEN.incrementAndGet();
    }

    public static int createWriterAttempts() {
        return CREATE_WRITER_ATTEMPTS.get();
    }

    public static long rowsWritten() {
        return ROWS_WRITTEN.get();
    }

    public static int liveWriters() {
        return LIVE_WRITERS.get();
    }

    public static List<String> failureMessages() {
        synchronized (FAILURE_MESSAGES) {
            return new ArrayList<>(FAILURE_MESSAGES);
        }
    }

    public static List<Long> openedGenerations() {
        return new ArrayList<>(OPENED_GENERATIONS);
    }
}
