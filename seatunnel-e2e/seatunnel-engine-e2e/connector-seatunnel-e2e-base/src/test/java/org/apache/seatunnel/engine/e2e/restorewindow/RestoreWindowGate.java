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

package org.apache.seatunnel.engine.e2e.restorewindow;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Process-wide rendezvous used by {@link RestoreWindowSinkWriter} and the E2E test that holds a
 * restored writer inside its restore step.
 *
 * <p>The sink fixture lives in the same JVM as the in-process Zeta cluster, so a static gate is
 * enough to make the otherwise tiny "task group is restoring" window observable: the test arms the
 * next write to fail, lets the pipeline fail and start its restore, and then keeps the restored
 * writer parked in its constructor (the engine's {@code restoreWriter} call) for as long as the
 * test needs to sample the checkpoint coordinator.
 */
public final class RestoreWindowGate {

    private static final ConcurrentMap<String, Window> WINDOWS = new ConcurrentHashMap<>();

    private RestoreWindowGate() {}

    /** Returns the gate for the given sink instance; creates it on first use. */
    public static Window window(String key) {
        return WINDOWS.computeIfAbsent(key, ignored -> new Window());
    }

    /** Replaces the gate for {@code key} so a repeated test run starts from a clean state. */
    public static void reset(String key) {
        WINDOWS.put(key, new Window());
    }

    /** Mutable state of one sink instance. */
    public static final class Window {

        private final AtomicBoolean failArmed = new AtomicBoolean(false);
        private final AtomicInteger writerCreations = new AtomicInteger();
        private final AtomicInteger restoreCalls = new AtomicInteger();
        private final AtomicInteger injectedFailures = new AtomicInteger();
        private final AtomicInteger rowsWritten = new AtomicInteger();
        private final ConcurrentMap<Long, String> snapshotStates = new ConcurrentHashMap<>();
        private final AtomicReference<String> restoredState = new AtomicReference<>();
        private final CountDownLatch restoreEntered = new CountDownLatch(1);
        private final CountDownLatch releaseRestore = new CountDownLatch(1);

        private Window() {}

        public void armNextWriteFailure() {
            failArmed.set(true);
        }

        public void disarmWriteFailure() {
            failArmed.set(false);
        }

        /** Returns true exactly once after {@link #armNextWriteFailure()}. */
        public boolean consumeWriteFailure() {
            if (failArmed.compareAndSet(true, false)) {
                injectedFailures.incrementAndGet();
                return true;
            }
            return false;
        }

        public void onRowWritten() {
            rowsWritten.incrementAndGet();
        }

        public int rowsWritten() {
            return rowsWritten.get();
        }

        void onWriterCreated() {
            writerCreations.incrementAndGet();
        }

        public void onRestored(String state) {
            restoredState.set(state);
            restoreCalls.incrementAndGet();
            restoreEntered.countDown();
        }

        public void onSnapshot(long checkpointId, String state) {
            snapshotStates.put(checkpointId, state);
        }

        /**
         * Blocks the restored writer until the test releases it.
         *
         * @throws InterruptedException if the test thread shuts the job down instead of releasing
         */
        public void awaitRestoreRelease() throws InterruptedException {
            if (!releaseRestore.await(120, TimeUnit.SECONDS)) {
                throw new IllegalStateException(
                        "the test did not release the restored writer within 120s");
            }
        }

        public boolean awaitRestoreEntered(long timeout, TimeUnit unit)
                throws InterruptedException {
            return restoreEntered.await(timeout, unit);
        }

        public void releaseRestore() {
            releaseRestore.countDown();
        }

        public int writerCreations() {
            return writerCreations.get();
        }

        public int restoreCalls() {
            return restoreCalls.get();
        }

        public int injectedFailures() {
            return injectedFailures.get();
        }

        public String restoredState() {
            return restoredState.get();
        }

        public String snapshotState(long checkpointId) {
            return snapshotStates.get(checkpointId);
        }

        public Map<Long, String> snapshotStates() {
            return snapshotStates;
        }
    }
}
