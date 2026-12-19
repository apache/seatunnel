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

package org.apache.seatunnel.engine.e2e.siblingrestore;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Test-JVM-wide coordination between {@link RetryableFailureTestSinkWriter} (running inside the
 * engine task) and the E2E test.
 *
 * <p>The first writer instance ever created for the flaky pipeline parks on its first row until the
 * test opens the permit, then throws exactly once. The test only opens the permit after it has
 * observed the sibling pipeline FINISHED, so the injected failure can never race the sibling's own
 * completion. Writers of the later (restored) attempt do not park and do not throw.
 */
public final class RetryableFailureGate {

    private static final long PERMIT_TIMEOUT_MINUTES = 5L;

    private static final AtomicBoolean FIRST_WRITER = new AtomicBoolean(true);
    private static final AtomicBoolean FAILURE_THROWN = new AtomicBoolean(false);

    private static volatile CountDownLatch failurePermit = new CountDownLatch(1);

    // Separate channel for the single-writer savepoint test. Record once per deployment.
    private static final BlockingQueue<String> ROUTES = new ArrayBlockingQueue<>(3);

    private static final AtomicBoolean FIRST_RESTORED_WRITER = new AtomicBoolean(true);

    static boolean claimRestoredWriter() {
        return FIRST_RESTORED_WRITER.compareAndSet(true, false);
    }

    public static void resetRoutes() {
        FIRST_RESTORED_WRITER.set(true);
        ROUTES.clear();
    }

    static void recordRoute(String route) {
        ROUTES.add(route);
    }

    public static String awaitRoute() throws InterruptedException {
        return ROUTES.poll(90, TimeUnit.SECONDS);
    }

    static volatile String initialOutput;
    static volatile String restoredOutput;

    public static String initialOutput() {
        return initialOutput;
    }

    public static String restoredOutput() {
        return restoredOutput;
    }

    private RetryableFailureGate() {}

    public static void reset() {
        initialOutput = null;
        restoredOutput = null;
        FIRST_WRITER.set(true);
        FAILURE_THROWN.set(false);
        failurePermit = new CountDownLatch(1);
    }

    /**
     * Claims the single injected failure. Returns true only for the first writer instance in this
     * JVM, so the restored attempt always behaves like a normal sink.
     */
    public static boolean claimFirstWriter() {
        return FIRST_WRITER.compareAndSet(true, false);
    }

    public static void awaitFailurePermit() throws InterruptedException {
        if (!failurePermit.await(PERMIT_TIMEOUT_MINUTES, TimeUnit.MINUTES)) {
            throw new IllegalStateException(
                    "The test never permitted the injected first-row failure");
        }
    }

    public static void permitFailure() {
        failurePermit.countDown();
    }

    public static void markFailureThrown() {
        FAILURE_THROWN.set(true);
    }

    public static boolean isFailureThrown() {
        return FAILURE_THROWN.get();
    }
}
