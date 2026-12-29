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

import org.apache.seatunnel.api.source.managed.PollContext;

/** Mutable poll budget owned by one Reader event-loop turn. */
public final class ManagedPollContext implements PollContext {
    private final long deadlineNanos;
    private static final int MAX_CLOCK_INTERVAL = 16;
    private final int maxRecords;
    private final long maxBytes;
    private int skippedChecks;
    private long previousCheck;
    private int emittedRecords;
    private long emittedBytes;

    public ManagedPollContext(int maxRecords, long maxBytes, long deadlineNanos) {
        if (maxRecords <= 0 || maxBytes <= 0) {
            throw new IllegalArgumentException("Managed poll budgets must be positive");
        }
        this.maxRecords = maxRecords;
        this.maxBytes = maxBytes;
        this.deadlineNanos = deadlineNanos;
    }

    @Override
    public int remainingRecords() {
        return Math.max(0, maxRecords - emittedRecords);
    }

    @Override
    public long remainingBytes() {
        return Math.max(0L, maxBytes - emittedBytes);
    }

    @Override
    public long deadlineNanos() {
        return deadlineNanos;
    }

    @Override
    public boolean shouldYield() {
        if (emittedRecords >= maxRecords || emittedBytes >= maxBytes) {
            return true;
        }
        if (skippedChecks > 0) {
            skippedChecks--;
            return false;
        }
        long now = System.nanoTime();
        long remaining = deadlineNanos - now;
        // Only amortize the soft deadline for fast turns. Count checks, not rows: a filter
        // may consume input without ever emitting. The independent hard watchdog stays active.
        if (previousCheck != 0L && now - previousCheck < 50000L && remaining > 500000L) {
            skippedChecks = MAX_CLOCK_INTERVAL - 1;
        }
        previousCheck = now;
        return remaining <= 0L;
    }

    @Override
    public void recordEmitted(long estimatedBytes) {
        long boundedBytes = Math.max(0L, estimatedBytes);
        emittedRecords++;
        emittedBytes = Math.addExact(emittedBytes, boundedBytes);
    }

    /** Returns the number of records emitted by this turn. */
    public int emittedRecords() {
        return emittedRecords;
    }

    /** Returns the estimated payload bytes emitted by this turn. */
    public long emittedBytes() {
        return emittedBytes;
    }
}
