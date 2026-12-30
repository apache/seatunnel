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

package org.apache.seatunnel.engine.server.task.source;

import java.util.concurrent.TimeUnit;

/**
 * A terminal barrier can be acknowledged before or after the owner applies the master's result.
 * Only the RPC success flag is written off-owner. Failures travel through the task failure path.
 */
final class FinalCheckpointGate {
    private volatile long checkpointId = -1;
    private volatile boolean acknowledged;
    private boolean applied;
    private long startedNanos;
    private long timeoutNanos;

    void begin(long id, long timeoutMillis) {
        if (isClosing()) {
            throw new IllegalStateException(
                    "Already closing for Source checkpoint " + checkpointId);
        }
        startedNanos = System.nanoTime();
        timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        checkpointId = id;
    }

    boolean isClosing() {
        return checkpointId >= 0;
    }

    void acknowledged(long id) {
        if (id == checkpointId) {
            acknowledged = true;
        }
    }

    void applied(long id) {
        if (id == checkpointId) {
            applied = true;
        }
    }

    void aborted(long id) {
        if (id == checkpointId) {
            throw new IllegalStateException("Final Source checkpoint aborted: " + id);
        }
    }

    boolean canClose(long nowNanos) {
        if (!isClosing()) {
            return false;
        }
        if (nowNanos - startedNanos >= timeoutNanos) {
            throw new IllegalStateException(
                    "Timed out closing Source checkpoint "
                            + checkpointId
                            + " (acknowledged="
                            + acknowledged
                            + ", applied="
                            + applied
                            + ")");
        }
        return acknowledged && applied;
    }
}
